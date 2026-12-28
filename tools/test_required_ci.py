"""Exercise the trusted PR command, ledger, registration and publication paths."""
import json
import re
import unittest
from unittest.mock import patch

import ci_command
import required_ci as gate
from test_ci_request_queue import WORKFLOWS, step
from test_native_verdict import evaluate, job_slice, truthy

HEAD = "a" * 40
NEW = "b" * 40


def event(verb="require", selectors="unit", **changes):
    env = dict(SHA=HEAD, BASE="develop", VERB=verb, NUMBER="1", COMMENT_ID="20", SELECTORS=selectors,
               GITHUB_EVENT_NAME="issue_comment", GITHUB_RUN_ID="100", GITHUB_RUN_ATTEMPT="1",
               STATE="success", EXPECTED_NATIVE="false", EXPECTED_CHECKS='{"fixed":["unit"]}',
               PLATFORM_RUN="success", PLATFORM_JOBS='{"unit":{"result":"success"}}')
    env.update(changes)
    return env


class API(gate.GitHub):
    def __init__(self):
        super().__init__("o/r")
        self.pulls = {n: dict(number=n, base=dict(ref="develop"), head=dict(sha=HEAD, repo=dict(full_name=self.repo)), state="open")
                      for n in (1, 2)}
        self.records = {1: [], 2: []}
        self.writes = []
        self.changes = {}
        self.runs = []

    def last_retarget(self, number, base, sha):
        return self.changes.get(number)

    def api(self, resource, body=None, pages=False):
        if body is not None:
            self.writes.append((resource, body))
            if resource.startswith("issues/"):
                records = self.records[int(resource.split("/")[1])]
                records.append(dict(body=body["body"], id=len(records) + 1, created_at="now", updated_at="now",
                                    user=dict(type="Bot", login="github-actions[bot]")))
            return {}
        if resource == "pulls?state=open&per_page=100" and pages:
            return list(self.pulls.values())
        if resource.startswith("actions/runs?"):
            page = int(resource.split("=")[-1])
            return {"workflow_runs": self.runs[100 * (page - 1):100 * page]}
        if resource.startswith("pulls/"):
            return self.pulls[int(resource.split("/")[1])]
        if resource.startswith("issues/") and pages:
            return self.records[int(resource.split("/")[1])]
        raise AssertionError(resource)


class TargetTests(unittest.TestCase):
    def test_latest_successful_change_across_both_event_types(self):
        api = gate.GitHub("o/r")
        manual = dict(currentRefName="topic", createdAt="2026-12-01T01:00:00Z")
        automatic = dict(oldBase="topic", newBase="main", createdAt="2026-12-01T02:00:00Z")
        for history in ([], [manual], [automatic], [manual, automatic], [automatic, manual]):
            latest = history[-1] if history else {}
            target = latest.get("newBase", latest.get("currentRefName", "develop"))
            pull = dict(headRefOid=HEAD, baseRefName=target, timelineItems=dict(nodes=history[-1:]))
            response = json.dumps(dict(data=dict(repository=dict(pullRequest=pull))))
            with patch("subprocess.check_output", return_value=response) as call:
                self.assertEqual(api.last_retarget(1, target, HEAD), latest.get("createdAt"))
                query = next(arg for arg in call.call_args.args[0] if arg.startswith("query="))
                self.assertIn("itemTypes:[BASE_REF_CHANGED_EVENT,AUTOMATIC_BASE_CHANGE_SUCCEEDED_EVENT], last:1", query)
                self.assertIn("on AutomaticBaseChangeSucceededEvent { createdAt oldBase newBase }", query)
                with self.assertRaises(ValueError):
                    api.last_retarget(1, target, NEW)
            if history:
                pull["baseRefName"] = "unexpected"
                with patch.object(api, "targets", return_value=dict(data=dict(repository=dict(pullRequest=pull)))):
                    with self.assertRaisesRegex(ValueError, "timeline target"):
                        api.last_retarget(1, "unexpected", HEAD)

    def test_deleted_base_discovers_stacks_before_and_after_the_move(self):
        def page(sha, base, changes):
            pull = dict(headRefOid=sha, baseRefName=base, timelineItems=dict(nodes=changes))
            return dict(data=dict(repository=dict(pullRequests=dict(nodes=[pull]))))
        pages = [page(HEAD, "topic", []), page(NEW, "main", [dict(oldBase="topic", newBase="main")]),
                 page("c" * 40, "main", [dict(oldBase="other", newBase="main")]),
                 page("d" * 40, "main", [dict(currentRefName="main")])]
        with patch("subprocess.check_output", return_value=json.dumps(pages)) as call:
            self.assertEqual(gate.GitHub("o/r").deleted_base_heads("topic"), {HEAD, NEW})
            self.assertIn("--paginate", call.call_args.args[0])


class RequiredTests(unittest.TestCase):
    def setUp(self):
        self.api = API()
        self.out = patch.object(gate, "write_output").start()
        self.addCleanup(patch.stopall)

    def check(self, state, sha=HEAD):
        resource, body = self.api.writes[-1]
        self.assertEqual(resource, "statuses/" + sha)
        self.assertEqual(body["context"], "Required requested CI")
        self.assertEqual(body["state"], state)

    def test_command_authorization_and_shape(self):
        env = dict(GITHUB_EVENT_NAME="issue_comment", ISSUE_NUMBER="1",
                   AUTHOR_ASSOCIATION="MEMBER", IS_PULL_REQUEST="true")
        with patch.object(ci_command, "write_output") as out:
            for verb, names in (("require", "unit race"), ("retry", ""), ("drop", "race unit")):
                cmd = "/ci " + verb + " " + names
                ci_command.run_request(dict(env, COMMENT_BODY=cmd))
                self.assertEqual(out.call_args.kwargs["verb"], verb)
                self.assertEqual(out.call_args.kwargs["selectors"], names)
                for changes in (dict(AUTHOR_ASSOCIATION="NONE"), dict(IS_PULL_REQUEST="false")):
                    ci_command.run_request(dict(env, COMMENT_BODY=cmd, **changes))
                    self.assertEqual(out.call_args.kwargs["command"], "refused")
            for bad in ("require", "drop", "retry all", "require unit\n/ci drop unit", "drop unit;"):
                ci_command.run_request(dict(env, COMMENT_BODY="/ci " + bad))
                self.assertEqual(out.call_args.kwargs["command"], "refused")
        for changes in (dict(GITHUB_EVENT_NAME="workflow_dispatch"), dict(GITHUB_RUN_ATTEMPT="2")):
            with self.assertRaises(ValueError):
                gate.apply(self.api, event(**changes), "register")
        self.api.pulls[1]["head"]["repo"]["full_name"] = "fork/r"
        with self.assertRaises(ValueError):
            gate.apply(self.api, event(), "register")
        self.assertEqual(self.api.writes, [])

    def test_no_requirement_including_dependabot(self):
        self.api.pulls[1]["user"] = dict(login="dependabot[bot]")
        gate.apply(self.api, event(GITHUB_EVENT_NAME="workflow_run"), "evaluate")
        self.check("success")
        self.out.assert_called_once_with(settled="true")

    def test_workflow_run_without_open_pr_settles_without_writing(self):
        with patch("builtins.print") as log:
            gate.apply(self.api, event(GITHUB_EVENT_NAME="workflow_run", SHA=NEW), "evaluate")
        self.assertIn(NEW, str(log.call_args))
        self.assertEqual(self.api.writes, [])
        self.out.assert_called_once_with(settled="true")

    def test_manual_refresh_without_open_pr_fails(self):
        with self.assertRaisesRegex(ValueError, "no open PR"):
            gate.apply(self.api, event(GITHUB_EVENT_NAME="workflow_dispatch", SHA=NEW), "evaluate")
        self.assertEqual(self.api.writes, [])
        self.out.assert_not_called()

    def test_workflow_run_with_unreadable_pulls_leaves_fallback_enabled(self):
        with patch.object(self.api, "open_pulls", side_effect=RuntimeError("lookup failed")):
            with self.assertRaisesRegex(RuntimeError, "lookup failed"):
                gate.apply(self.api, event(GITHUB_EVENT_NAME="workflow_run"), "evaluate")
        self.assertEqual(self.api.writes, [])
        self.out.assert_not_called()

    def test_register_before_acknowledgement_and_drop_exactly_one_set(self):
        gate.apply(self.api, event(selectors="race unit"), "register")
        self.assertEqual(self.api.writes[0][1]["state"], "pending")
        self.assertEqual(self.api.writes[1][0], "issues/1/comments")
        self.check("pending")
        for verb, selectors in (("require", "unit race"), ("drop", "unit"), ("drop", "none")):
            gate.apply(self.api, event(verb, selectors, COMMENT_ID="21"), "prepare")
            self.assertTrue(self.out.call_args.kwargs["note"])
        self.assertEqual(len(self.api.records[1]), 1)
        gate.apply(self.api, event("drop", "race unit", COMMENT_ID="21"), "register")
        self.check("success")
        self.assertEqual(len(self.api.records[1]), 2)

    def test_shared_commit_requires_all_prs_and_all_selections(self):
        for env in (event(), event(NUMBER="2"), event(selectors="race", COMMENT_ID="21")):
            gate.apply(self.api, env, "register")
        gate.apply(self.api, event(), "result")
        self.check("pending")
        gate.apply(self.api, event(NUMBER="2"), "result")
        self.check("pending")
        gate.apply(self.api, event(selectors="race", COMMENT_ID="21", STATE="failure"), "result")
        self.check("failure")

    def test_push_retry_and_late_or_foreign_results(self):
        gate.apply(self.api, event(), "register")
        gate.apply(self.api, event(), "result")
        self.check("success")
        self.api.pulls[1]["head"]["sha"] = NEW
        gate.evaluate(self.api, NEW)
        self.check("pending", NEW)
        retry = event("retry", "unit", SHA=NEW, COMMENT_ID="21", GITHUB_RUN_ID="101")
        gate.apply(self.api, retry, "register")
        for changes in (dict(COMMENT_ID="20"), dict(GITHUB_RUN_ID="100"), dict(GITHUB_RUN_ATTEMPT="2")):
            gate.apply(self.api, dict(retry, **changes), "result")
            self.check("pending", NEW)
        gate.apply(self.api, retry, "result")
        self.check("success", NEW)
        gate.apply(self.api, dict(retry, COMMENT_ID="20", STATE="failure"), "result")
        self.check("success", NEW)

    def test_delete_signal_holds_shared_head_until_fresh_runs(self):
        env = dict(GITHUB_EVENT_NAME="delete", DELETED_BRANCH="topic")
        self.api.pulls[1]["base"]["ref"] = "topic"
        with patch.object(self.api, "deleted_base_heads", return_value={HEAD}) as heads:
            gate.apply(self.api, env, "evaluate")
            heads.assert_called_once_with("topic")
            self.check("pending")
            self.api.pulls[1]["base"]["ref"] = "main"
            self.api.changes[1] = "2026-12-01T00:00:01Z"
            gate.apply(self.api, env, "evaluate")
            self.check("pending")
            self.api.runs = [dict(head_sha=HEAD, event="pull_request", created_at="2026-12-01T00:00:02Z",
                                  pull_requests=[dict(number=1, base=dict(ref="main"))], path=path)
                             for path in [gate.RELEASE]]
            gate.apply(self.api, env, "evaluate")
            self.check("success")
            with patch.object(self.api, "open_pulls", side_effect=ValueError("interrupted")):
                with self.assertRaisesRegex(ValueError, "interrupted"):
                    gate.apply(self.api, env, "evaluate")
            self.check("pending")

    def test_unlinked_fork_runs_need_a_new_pr_against_the_intended_base(self):
        self.api.pulls[1]["head"]["repo"]["full_name"] = "other/fork"
        self.api.changes[1] = "2026-12-01T00:00:01Z"
        self.api.runs = [dict(head_sha=HEAD, event="pull_request", created_at="2026-12-01T00:00:02Z",
                              pull_requests=[], path=path) for path in gate.REQUIRED_WORKFLOWS]
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        self.assertIn("fork PR recovery", self.api.writes[-1][1]["description"])
        self.api.pulls[3] = dict(self.api.pulls.pop(1), number=3)
        self.api.records[3] = []
        gate.evaluate(self.api, HEAD)
        self.check("success")

    def test_retarget_without_requirements_holds_every_publisher_on_shared_head(self):
        gate.evaluate(self.api, HEAD)
        self.check("success")
        self.api.pulls[1]["base"]["ref"] = "support/0.1"
        self.api.changes[1] = "2026-12-01T00:00:01Z"
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        for phase in ("register", "result"):
            gate.apply(self.api, event(NUMBER="2"), phase)
            self.check("pending")
        paths = sorted(gate.REQUIRED_WORKFLOWS - {gate.BASELINE} | {gate.RELEASE})
        run = dict(head_sha=HEAD, event="pull_request", created_at="2026-12-01T00:00:02Z",
                   pull_requests=[dict(number=1, base=dict(ref="support/0.1"))], path=paths[0])
        self.api.runs = [dict(run, path=path) for path in paths[1:]]
        for change in (dict(created_at=self.api.changes[1]), dict(head_sha=NEW), dict(event="push"),
                       dict(pull_requests=[]), dict(pull_requests=[dict(number=2, base=dict(ref="support/0.1"))]),
                       dict(pull_requests=[dict(number=1, base=dict(ref="develop"))])):
            self.api.runs.append(run | change)
            gate.evaluate(self.api, HEAD)
            self.check("pending")
        self.api.runs.extend([dict(run, path="other")] * 100 + [run])
        gate.evaluate(self.api, HEAD)
        self.check("success")
        self.api.changes[1] = "2026-12-01T00:00:03Z"
        gate.evaluate(self.api, HEAD)
        self.check("pending")

    def test_retarget_to_main_needs_only_the_release_matrix(self):
        # The push to develop checks the commit that a promotion offers.
        self.api.pulls[1]["base"]["ref"] = "main"
        self.api.changes[1] = "2026-12-01T00:00:01Z"
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        self.api.runs = [dict(head_sha=HEAD, event="pull_request", created_at="2026-12-01T00:00:02Z", path=gate.RELEASE,
                              pull_requests=[dict(number=1, base=dict(ref="main"))])]
        gate.evaluate(self.api, HEAD)
        self.check("success")

    def test_retarget_requires_fresh_attempt_even_on_shared_head(self):
        gate.apply(self.api, event(), "register")
        gate.apply(self.api, event(), "result")
        self.check("success")
        self.api.pulls[1]["base"]["ref"] = "support/0.1"
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        retry = event("retry", "", BASE="support/0.1", COMMENT_ID="21", GITHUB_RUN_ID="101")
        gate.apply(self.api, retry, "prepare")
        self.out.assert_called_with(selectors="unit", note="")
        retry["SELECTORS"] = "unit"
        gate.apply(self.api, retry, "register")
        gate.apply(self.api, dict(retry, BASE="develop"), "result")
        self.check("pending")
        gate.apply(self.api, retry, "result")
        self.check("success")

    def test_retarget_during_planning_or_execution(self):
        self.api.pulls[1]["base"]["ref"] = "main"
        with self.assertRaisesRegex(ValueError, "changed while planning"):
            gate.apply(self.api, event(), "register")
        self.assertFalse(self.api.writes)
        gate.apply(self.api, event(BASE="main"), "register")
        self.api.pulls[1]["base"]["ref"] = "develop"
        gate.apply(self.api, event(BASE="main"), "result")
        self.check("pending")
        gate.apply(self.api, event("drop", COMMENT_ID="21"), "register")
        self.check("success")
        gate.apply(self.api, event(COMMENT_ID="22"), "register")
        gate.apply(self.api, event(BASE="main"), "result")
        self.check("pending")

    def test_legacy_pass_needs_a_bound_retry(self):
        for phase in ("register", "result"):
            gate.apply(self.api, event(), phase)
        for comment in self.api.records[1]:
            record = gate.ledger([comment], 1)[0]
            del record["base"]
            record["v"] = 1
            comment["body"] = gate.line(record)
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        self.api.pulls[1]["base"]["ref"] = None
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        self.api.pulls[1]["base"]["ref"] = "develop"
        gate.apply(self.api, event("retry", "", COMMENT_ID="21"), "prepare")
        self.out.assert_called_with(selectors="unit", note="")

    def test_retry_preserves_the_original_architecture_and_rotates(self):
        gate.apply(self.api, event(selectors="arch:arm64 row"), "register")
        gate.apply(self.api, event(COMMENT_ID="21"), "register")
        gate.apply(self.api, event("retry", "", COMMENT_ID="22"), "prepare")
        self.out.assert_called_with(selectors="arch:arm64 row", note="")
        gate.apply(self.api, event("retry", "arch:arm64 row", COMMENT_ID="22"), "register")
        gate.apply(self.api, event("retry", "", COMMENT_ID="23"), "prepare")
        self.out.assert_called_with(selectors="unit", note="")

    def test_non_success_or_absence_never_passes(self):
        both = event(EXPECTED_NATIVE="true", NATIVE_RUN="success", NATIVE_VERDICT="success")
        self.assertEqual(gate.result(both), "success")
        self.assertEqual(gate.result(event(EXPECTED_CHECKS='{"fixed":[]}')), "error")
        for name in ("NATIVE_RUN", "NATIVE_VERDICT", "PLATFORM_RUN"):
            for result in ("cancelled", "skipped", "failure", ""):
                self.assertNotEqual(gate.result(dict(both, **{name: result})), "success")
        for partial in ("", "{}", '{"unit":{"result":"skipped"}}', '{"unit":{"result":"cancelled"}}'):
            self.assertEqual(gate.result(event(PLATFORM_JOBS=partial)), "error")
        self.assertEqual(gate.result(event(EXPECTED_CHECKS='{"fixed":["race","unit"]}')), "error")

    def test_untrusted_or_corrupted_ledger_cannot_supply_evidence(self):
        gate.apply(self.api, event(), "register")
        row = self.api.records[1][0]
        self.assertEqual(gate.ledger([dict(row, user=dict(login="someone", type="User"))], 1), [])
        for changes in (dict(updated_at="later"), dict(body=gate.MARKER + "broken")):
            with self.assertRaises(ValueError):
                gate.ledger([dict(row, **changes)], 1)
        with self.assertRaises(ValueError):
            gate.ledger([row], 2)
        self.out.reset_mock()
        with patch.object(self.api, "comments", side_effect=RuntimeError("unavailable")):
            with self.assertRaises(RuntimeError):
                gate.apply(self.api, {"SHA": HEAD}, "evaluate")
        self.out.assert_not_called()

    def test_record_fields_are_checked_independently(self):
        gate.apply(self.api, event(), "register")
        record, = gate.ledger(self.api.records[1], 1)
        for value in ([], dict(record, op="unknown")):
            with self.assertRaisesRegex(ValueError, "unknown operation"):
                gate.validate(value, 1)
        unknown_version = dict(record, v=3)
        del unknown_version["base"]
        with self.assertRaisesRegex(ValueError, "wrong record"):
            gate.validate(unknown_version, 1)
        for changes, message in (
                (dict(op="result", state="pending"), "invalid result"),
                (dict(base=1), "missing base"), (dict(base=""), "missing base"),
                (dict(base="two words"), "missing base"),
                (dict(extra=True), "wrong record"),
                (dict(pull=2), "wrong record"), (dict(pull=True), "invalid attempt"),
                (dict(run=0), "invalid attempt"), (dict(attempt=-1), "invalid attempt"),
                (dict(comment=1.0), "invalid attempt"), (dict(sha="short"), "invalid revision"),
                (dict(selectors=None), "invalid revision"), (dict(selectors=[]), "invalid revision"),
                (dict(selectors=[f"s{i:02}" for i in range(gate.MAX_SELECTORS + 1)]), "invalid revision"),
                (dict(selectors=[1]), "invalid revision"), (dict(selectors=["a" * 161]), "invalid revision"),
                (dict(selectors=["!"]), "invalid revision"), (dict(selectors=["unit", "race"]), "invalid revision"),
                (dict(selectors=["unit", "unit"]), "invalid revision")):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, message):
                gate.validate(record | changes, 1)

    def test_only_intact_first_lines_from_the_bot_count(self):
        gate.apply(self.api, event(), "register")
        row, = self.api.records[1]
        first = row["body"].splitlines()[0]
        for user in (dict(type="Bot", login="other"), dict(type="User", login="github-actions[bot]")):
            self.assertEqual(gate.ledger([dict(row, user=user)], 1), [])
        self.assertEqual(gate.ledger([dict(row, body="ordinary comment")], 1), [])
        for changes, message in ((dict(body="intro\n" + first), "misplaced"),
                                 (dict(body=first.removesuffix(" -->")), "malformed"),
                                 (dict(created_at="", updated_at=""), "edited")):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, message):
                gate.ledger([row | changes], 1)

    def test_attempt_lifecycle_and_publication_refusals(self):
        gate.apply(self.api, event(), "register")
        record, = gate.ledger(self.api.records[1], 1)
        result = dict(record, op="result", state="success")
        self.assertEqual(gate.active([result]), {})
        with self.assertRaisesRegex(ValueError, "retry without"):
            gate.active([dict(record, op="retry")])
        with self.assertRaisesRegex(ValueError, "duplicate attempt"):
            gate.active([record, result, result])
        for key in ("pull", "comment", "run", "attempt", "sha", "base"):
            foreign = dict(result, **{key: result[key] * 2})
            with self.subTest(key=key):
                self.assertEqual(gate.active([record, foreign]), gate.active([record]))
        for expected, reason in ((dict(record, base="main"), "no longer"),
                                 (result, "not yet visible")):
            with self.subTest(expected=expected), self.assertRaisesRegex(ValueError, reason):
                gate.evaluate(self.api, HEAD, expected)
        self.api.writes.clear()
        gate.evaluate(self.api, NEW, expected=result)
        self.assertFalse(self.api.writes)

    def test_retarget_hold_preserves_failure_and_only_names_waiting_prs(self):
        self.api.pulls[2]["head"]["repo"] = None
        self.api.changes[1] = "2026-12-01T00:00:01Z"
        gate.evaluate(self.api, HEAD)
        self.check("pending")
        self.assertIn("Push or reopen", self.api.writes[-1][1]["description"])
        gate.apply(self.api, event(), "register")
        gate.apply(self.api, event(STATE="failure"), "result")
        self.check("failure")

    def test_older_commands_and_reruns_cannot_plan_new_attempts(self):
        gate.apply(self.api, event(), "register")
        gate.apply(self.api, event(selectors="race", COMMENT_ID="19"), "prepare")
        self.out.assert_called_with(selectors="race", note="")
        for env in (event("drop"), event("retry", "", COMMENT_ID="19"),
                    event(selectors="race", COMMENT_ID="21", GITHUB_RUN_ATTEMPT="2")):
            with self.subTest(env=env):
                gate.apply(self.api, env, "prepare")
                self.assertEqual(self.out.call_args.kwargs["selectors"], "")
                self.assertTrue(self.out.call_args.kwargs["note"])
        gate.apply(self.api, event(), "result")
        gate.apply(self.api, event("retry", "", COMMENT_ID="21"), "prepare")
        self.assertEqual(self.out.call_args.kwargs["selectors"], "")
        self.assertIn("No selection", self.out.call_args.kwargs["note"])

    def test_invalid_commands_and_stale_registration_do_not_write(self):
        for changes, reason in ((dict(SHA="short"), "missing full"),
                                (dict(GITHUB_EVENT_NAME="push"), "PR comment"),
                                (dict(VERB="run"), "PR comment"),
                                (dict(SHA=NEW), "changed while planning"),
                                (dict(GITHUB_RUN_ATTEMPT="2"), "no longer current"),
                                (dict(SELECTORS="unit race"), "no longer current"),
                                (dict(VERB="drop"), "no longer current")):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, reason):
                gate.apply(self.api, event(**changes), "register")
        with self.assertRaisesRegex(ValueError, "unknown phase"):
            gate.apply(self.api, event(), "other")
        self.assertFalse(self.api.writes)
        with patch("builtins.print") as output:
            gate.apply(self.api, event(PLATFORM_RUN="cancelled"), "coverage")
            output.assert_called_once_with("error")
        for changes in (dict(EXPECTED_NATIVE="yes"), dict(EXPECTED_CHECKS='{"fixed":{}}')):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "invalid plan"):
                gate.result(event(**changes))
        for pages in ([], [[1], {}]):
            with patch("subprocess.check_output", return_value=json.dumps(pages)), self.assertRaisesRegex(ValueError, "paged"):
                gate.GitHub("o/r").comments(1)

    def test_pages_are_combined(self):
        api = gate.GitHub("o/r")
        with patch("subprocess.check_output", return_value=json.dumps([[1], [2]])) as run:
            self.assertEqual(api.comments(1), [1, 2])
        self.assertIn("--paginate", run.call_args.args[0])
        self.assertIn("--slurp", run.call_args.args[0])


class WorkflowTests(unittest.TestCase):
    def test_only_validated_requests_can_register(self):
        text = (WORKFLOWS / "ci-command-request.yml").read_text()
        request = job_slice(text, "request")
        self.assertLess(request.index("ci_command.py pull"), request.index("required_ci.py prepare"))
        self.assertLess(request.index("scenario_plan.py plan --revision"), request.index("required_ci.py register"))
        self.assertIn("if: steps.verdict.outputs.accepted == 'true' && steps.parse.outputs.verb != 'run'", request)
        self.assertIn('test "$PLANNED" != true || test "$HAS_WORK" != true', request)
        self.assertIn("steps.parse.outputs.verb != 'drop' && steps.register.outputs.settled == 'true'", request)
        report = job_slice(text, "report")
        self.assertIn("PLATFORM_JOBS: ${{ needs.checks.outputs.conclusions }}", report)
        self.assertIn("NATIVE_VERDICT: ${{ needs.verdict.result }}", report)
        self.assertIn("value: ${{ toJSON(jobs) }}", (WORKFLOWS / "platform-checks.yml").read_text())

    def test_every_publisher_withdraws_a_status_if_its_evaluation_did_not_finish(self):
        pipeline = (WORKFLOWS / "ci-command-request.yml").read_text()
        refresh = (WORKFLOWS / "requested-ci-gate.yml").read_text()
        self.assertIn("on:\n  delete:", refresh)
        self.assertIn("github.event_name == 'delete' && github.event.ref_type == 'branch'", refresh)
        self.assertIn("DELETED_BRANCH: ${{ github.event.ref }}", refresh)
        self.assertNotIn("pull_request_target", refresh)
        self.assertIn("workflows: [Basic CI, Code quality, PR native, Release matrix, PR target]", refresh)
        self.assertIn("types: [requested, completed]", refresh)
        self.assertIn("github.event.workflow_run.event == 'pull_request'", refresh)
        self.assertIn("github.ref == format('refs/heads/{0}', github.event.repository.default_branch)", refresh)
        for text, job, publisher, sha in (
            (pipeline, "request", "register", "steps.pull.outputs.sha"),
            (pipeline, "report", "evaluate", "needs.request.outputs.sha"),
            (refresh, "evaluate", "evaluate", "github.event.workflow_run.head_sha || inputs.sha"),
        ):
            body = job_slice(text, job)
            self.assertEqual(re.findall(r"^          ref: (.*)$", body, re.M), ["${{ github.workflow_sha }}"])
            self.assertIn("persist-credentials: false", body)
            self.assertIn("statuses: write", body)
            last = step(text, job, "Withdraw an unsettled required status")
            self.assertTrue(body.rstrip().endswith(last.rstrip()))
            self.assertIn("SHA: ${{ " + sha + " }}", last)
            self.assertIn('-f state=error', last)
            self.assertIn("-f context='Required requested CI'", last)
            condition = re.search(r"^        if: (.*)$", last, re.M)[1]
            self.assertTrue(condition.startswith("always() && "))
            for settled in (None, "", "false", "true"):
                context = {"steps": {publisher: {"outputs": {"settled": settled}},
                                     "pullcheck": {"outputs": {"pull": "accepted"}},
                                     "parse": {"outputs": {"verb": "require"}},
                                     "verdict": {"outputs": {"accepted": "true"}}},
                           "needs": {"request": {"outputs": {"verb": "retry"}}}}
                self.assertEqual(truthy(evaluate(condition.replace("success()", "true"), context)),
                                 settled != "true", job)


if __name__ == "__main__":
    unittest.main()
