from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, call, patch

import publication_trial as trial
import test_release_events as events
from test_native_verdict import evaluate, truthy
from test_release import result


class Trial(unittest.TestCase):
    def test_retarget_edit_push_and_changed_head(self):
        source = events.Events()
        source.setUp()
        source.env["GITHUB_WORKFLOW_SHA"] = events.CONTROLLER
        source.pr["base"]["ref"] = trial.TARGET
        source.env.update(GITHUB_EVENT_NAME="workflow_run", GITHUB_RUN_ATTEMPT="1")
        head = source.pr["head"]["sha"]
        commit = dict(tree="e"*40, parents=[events.BASE, head])
        check = dict(name=trial.CHECK, run_id=42, run_attempt=1, status="completed",
                     conclusion="success", head_sha=events.CONTROLLER)

        def get(path):
            if path.startswith("actions/runs/42/attempts/1/jobs?"):
                return dict(total_count=1, jobs=[check])
            if path.startswith("pulls/"):
                return source.pr
            if path.startswith("git/ref"):
                return source.tip()
            if "/pulls?" in path:
                return [dict(source.pr, merged_at="now", merge_commit_sha="f"*40)]
            return dict(workflow_runs=[dict(id=42, run_attempt=1, status="completed", conclusion="success",
                        display_title=f"Trial edited {trial.TARGET} 8 {head}", event="workflow_run",
                        repository=source.pr["base"]["repo"], head_sha=events.CONTROLLER, path=trial.WORKFLOW)])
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
            env = dict(source.env, GITHUB_EVENT_NAME="push", GITHUB_SHA="f"*40, GITHUB_REF_PROTECTED="true",
                       GITHUB_REF="refs/heads/"+trial.TARGET, GITHUB_WORKFLOW_SHA="f"*40)
            push = trial.route(env, dict(ref="refs/heads/"+trial.TARGET, after="f"*40,
                                         before=events.BASE, deleted=False), get)
            data = dict(before, attempt=1, scope="bounded", cleanup="verified", reuse="")
            reference = "42/1/" + trial.fingerprint(data)
            self.assertEqual(trial.reuse(push, "bounded", get, lambda *args: [data]), (reference, ""))
            self.assertEqual(trial.reuse(push, "different", get, lambda *args: [data]), ("", ""))
            with self.assertRaisesRegex(ValueError, "expected equivalent control"):
                trial.reuse(push, "different", get, lambda *args: [data], mismatch=True)
            for change in (dict(name="Other"), dict(run_attempt=2), dict(conclusion="skipped")):
                with patch.dict(check, change), self.assertRaises(ValueError):
                    trial.reuse(push, "bounded", get, lambda *args: [data])
            for changes in (dict(head="1"*40), dict(cleanup="leaked"), dict(attempt=2), dict(tree="0"*40)):
                with self.assertRaises(ValueError):
                    trial.reuse(push, "bounded", get, lambda *args: [dict(data, **changes)])
            with self.assertRaises(ValueError):
                trial.reuse(push, "bounded", get, lambda *args: [])

    def test_signal_filter_and_corrected_head(self):
        source = events.Events()
        source.setUp()
        source.env["GITHUB_WORKFLOW_SHA"] = events.CONTROLLER
        source.pr["base"]["ref"] = trial.TARGET
        source.env.update(GITHUB_EVENT_NAME="workflow_run")
        workflow = (trial.release.planner.ROOT / trial.WORKFLOW).read_text()
        condition = workflow.split("    if: >-\n")[1].split("    runs-on:")[0].strip()
        for action, changes, enabled in (("edited", {"title": {}}, False), ("synchronize", {}, True)):
            signal = source.signal(action, changes)
            github = dict(event=signal, event_name="workflow_run", repository=trial.release.REPOSITORY)
            self.assertEqual(truthy(evaluate(condition, dict(github=github, vars=dict(PUBLICATION_TRIAL="enabled")))),
                             enabled)
        source.pr["head"]["sha"] = "1"*40
        source.pr["merge_commit_sha"] = "2"*40
        with self.assertRaisesRegex(ValueError, "superseded"):
            trial.route(source.env, signal, Mock(return_value=source.pr))
        fresh = source.signal("synchronize")
        fresh["workflow_run"]["id"] = 18
        with patch("promotion.commit", return_value=dict(tree="3"*40, parents=[events.BASE, "1"*40])):
            routed = trial.route(dict(source.env, GITHUB_RUN_ID="43"), fresh, Mock(side_effect=[source.pr, source.tip()]))
        self.assertEqual((routed["signal_run"], routed["run"], routed["tested"]), (18, 43, "2"*40))

    def test_push_decision_and_two_row_verdict(self):
        with tempfile.TemporaryDirectory() as directory, patch("publication_trial.observation") as read:
            root = Path(directory)
            event = root/"event.json"
            ref = "refs/heads/" + trial.TARGET
            event.write_text(json.dumps(dict(ref=ref, after=events.BASE, before=events.HEAD, deleted=False)))
            env = dict(GITHUB_REPOSITORY=trial.release.REPOSITORY, GITHUB_EVENT_NAME="push", GITHUB_REF=ref,
                       GITHUB_SHA=events.BASE, GITHUB_WORKFLOW_SHA=events.BASE, GITHUB_REF_PROTECTED="true",
                       GITHUB_EVENT_PATH=str(event), GITHUB_RUN_ID="7", GITHUB_RUN_ATTEMPT="1", RUNNER_TEMP=directory)
            plan = trial.release.build(events.BASE, trial.release.planner.load_catalog_document(), "rehearse")
            scope = trial.fingerprint([plan["batches"], trial.release.native_env.IMAGE])
            read.return_value = dict(run=42, attempt=2, scope=scope)
            reference = "42/2/" + trial.fingerprint(read.return_value)

            def run(command, **values):
                output = io.StringIO()
                with patch.dict(os.environ, env | values), redirect_stdout(output), patch(
                        "promotion.commit", return_value=dict(tree="3"*40, parents=[events.HEAD, events.MERGE])):
                    trial.main(command)
                if command == "plan":
                    return dict(line.split("=", 1) for line in output.getvalue().splitlines())
                return json.loads((root/"trial.json").read_text())

            for force in ("false", "true"):
                env["FORCE_MISMATCH"] = force
                outputs = run("plan")
                env.update({name.upper(): outputs[name] for name in ("matrix", "trial", "reuse", "control")})
                self.assertEqual(outputs["sha"], events.BASE)
                read.side_effect = ValueError("missing source")
                with self.assertRaises(ValueError):
                    run("verify", NATIVE="skipped")
                if force == "false":
                    self.assertEqual(run("plan")["reuse"], "")
                    read.side_effect = None
                    self.assertEqual(run("verify", NATIVE="skipped")["reuse"], reference)
                    continue
                with self.assertRaisesRegex(ValueError, "missing source"):
                    run("plan")
                read.side_effect = None
                self.assertEqual((outputs["reuse"], outputs["control"]), ("", reference))
                with self.assertRaisesRegex(ValueError, "mismatch control changed"):
                    run("verify", NATIVE="success", CONTROL="")
                with self.assertRaisesRegex(ValueError, "different rehearsal matrix"):
                    run("verify", NATIVE="success", MATRIX=json.dumps(dict(plan, batches=plan["batches"][:1])))
                with self.assertRaisesRegex(ValueError, "incomplete trial"):
                    run("verify", NATIVE="skipped")
                for batch, arch in enumerate(("amd64", "arm64")):
                    row = trial.release.REHEARSAL_ROW
                    folder = root/"results"/f"scenario-7-1-{batch}-0-{row}"
                    folder.mkdir(parents=True)
                    record = dict(result(row, arch=arch), native_cleanup="verified")
                    (folder/"result.json").write_text(json.dumps(record))
                    (folder/"cleanup-inventory.json").write_text('{"verdict":"verified"}')
                    if batch == 0:
                        with self.assertRaisesRegex(ValueError, "no result"):
                            run("verify", NATIVE="success")
                self.assertEqual(run("verify", NATIVE="success")["control"], reference)
