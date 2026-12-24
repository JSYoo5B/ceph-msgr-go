"""Exercise the full controller scope with synthetic hosted results."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import candidate_check as candidate
import release
import test_release_events as events
from test_native_verdict import record


def fixture():
    source = events.Events()
    source.setUp()
    event = source.select()
    plan = release.build(event["tested"], release.planner.load_catalog_document(), "qualify")
    plan.update(execution=event, runtime_images=dict.fromkeys(release.IMAGE_SOURCES, release.native_env.IMAGE),
                windows=[row for row, _ in release.windows_interop.PROFILES])
    platform = release.planner.CHECKS_WORKFLOW.read_text()
    plan["coverage"] = release.coverage(plan, platform)
    plan["coverage_sha256"] = release.fingerprint(plan["coverage"])
    names = release.expected_names(plan, 1, platform)
    jobs = [dict(name=name, id=i, run_id=42, run_attempt=1, status="completed", conclusion="success",
                 head_sha=event["controller"], started_at="2026-01-01T01:01:00Z", completed_at="2026-01-01T01:02:00Z")
            for i, name in enumerate(sorted(names)) if name.startswith(("Native", "Platform"))]
    return plan, jobs


def compact(folder):
    key = "-".join(folder.name.split("-")[1:5])
    directory = folder.parent.parent/"records"/("native-qualification-" + key)
    directory.mkdir(parents=True, exist_ok=True)
    row = json.loads((folder/"result.json").read_text())
    data = dict(result=row, sha256={})
    tests = dict(passed=True)
    if (folder/"release-retry.json").exists():
        data["retry"] = json.loads((folder/"release-retry.json").read_text())
        tests["expected"] = data["retry"]["failed"]
        for name in ("native-tests.json", "cleanup-inventory.json", "ceph-tests.log"):
            data["sha256"]["first-failure/" + name] = "1"*64
    (folder/"tests.json").write_text(json.dumps(tests))
    for path in folder.iterdir():
        name = path.name if path.name == "release-retry.json" else "scenario-result/" + path.name
        data["sha256"][name] = hashlib.sha256(path.read_bytes()).hexdigest()
    (directory/"qualification-record.json").write_text(json.dumps(data))


def results(plan, root):
    root.mkdir(exist_ok=True)
    for batch in plan["batches"]:
        for i, job in enumerate(batch["include"]):
            arch = job.get("arch", "amd64")
            _, row = record(job, run_id=42, commit=plan["sha"], planned_arch=arch, runner_arch=arch,
                            controller_sha=plan["execution"]["controller"], architecture_check="matched",
                            image=release.native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"], image_id="sha256:" + "1" * 64, go_version="1.27.5")
            folder = root / f"scenario-42-1-{batch['batch']}-{i}-{job['scenario']}"
            folder.mkdir()
            (folder / "result.json").write_text(json.dumps(row))
            (folder / "cleanup-inventory.json").write_text('{"verdict":"verified"}')
            compact(folder)
    return folder


class Candidate(unittest.TestCase):
    def test_target_and_producer(self):
        source = events.Events()
        source.setUp()
        first = source.select()
        source.pr["base"]["ref"] = "support/0.1"
        source.pr["head"]["ref"] = "fix/topic"
        second = source.select("edited", {"base": {"ref": {"from": "main"}}})
        self.assertEqual(first["head"], second["head"])
        self.assertEqual(candidate.context(first), "Release candidate validated (main)")
        self.assertEqual(candidate.context(second), "Release candidate validated (support/0.1)")
        for change in (dict(stage="plan"), dict(event="push"), dict(event="workflow_dispatch"),
                       dict(mode="rehearse"), dict(mode="representative"), dict(mode="replay")):
            with self.assertRaises(ValueError):
                candidate.context(first | change)
        self.assertNotEqual(candidate.identity(first, "a"), candidate.identity(first, "b"))

    def test_complete_matrix(self):
        plan, jobs = fixture()
        event = plan["execution"]
        def get(path):
            if "/jobs?" in path:
                page = int(path.split("page=")[-1])
                return dict(total_count=len(jobs), jobs=jobs[(page-1)*100:page*100])
            return dict(id=42, path=release.WORKFLOW, event="workflow_run", head_sha=event["controller"], run_attempt=1)
        self.assertEqual(len(candidate.matrix_jobs(plan, 1, get)), len(jobs))
        for field, value in (("conclusion", "cancelled"), ("conclusion", "skipped"), ("run_attempt", 2)):
            with patch.dict(jobs[-1], {field: value}), self.assertRaises(ValueError):
                candidate.matrix_jobs(plan, 1, get)
        jobs.pop()
        with self.assertRaises(ValueError):
            candidate.matrix_jobs(plan, 1, get)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, RELEASE_EXECUTION=json.dumps(event)):
            root = Path(tmp)/"results"
            folder = results(plan, root)
            args = SimpleNamespace(plan=root / "plan.json", mode="qualify", sha=plan["sha"], run=42,
                                   attempt=1, results=root)
            args.plan.write_text(json.dumps(plan))
            release.verdict(args)
            retry = folder / "release-retry.json"
            retry.write_text('{"passed_on_retry":false}')
            with self.assertRaises(ValueError):
                release.verdict(args)
            retry.write_text('{"passed_on_retry":true}')
            release.verdict(args)
            inventory = folder / "cleanup-inventory.json"
            inventory.write_text('{"verdict":"leaked"}')
            with self.assertRaises(ValueError):
                release.verdict(args)
            inventory.write_text('{"verdict":"verified"}')
            args.attempt = 2
            args.plan.write_text(json.dumps(dict(plan, plan_attempt=2)))
            with self.assertRaises(ValueError):
                release.verdict(args)
            args.plan.write_text(json.dumps(plan))
            (folder / "result.json").unlink()
            with self.assertRaises(ValueError):
                release.verdict(args)

    def test_publish_and_retire_only_the_superseded_controller(self):
        event = events.Events()
        event.setUp()
        current = event.select()
        digest = "a"*64
        old = dict(id=40, path=release.WORKFLOW, event="workflow_run", status="in_progress",
                   display_title="candidate synchronize main 8 " + "9"*40)
        runs = [old, dict(old, id=41, display_title=old["display_title"].replace("main 8", "main 9")),
                dict(old, id=39, event="push"), dict(old, id=38, event="workflow_dispatch")]
        def pages(url, key):
            return runs if "status=in_progress" in url else []
        env = dict(PLAN_DIGEST=digest, PLANNED_EVENT=json.dumps(current))
        with patch.dict(os.environ, env), patch("release.event_execution", return_value=current) as live, \
                patch("release.api", return_value={"id": 77}) as api, patch("periodic.pages", pages), \
                patch("subprocess.run") as command, patch("builtins.print") as output:
            candidate.main("open")
            api.assert_called_once_with("check-runs", dict(name="Release candidate validated (main)",
                head_sha=current["tested"], external_id="42:8:" + digest, status="in_progress",
                details_url=f"https://github.com/{release.REPOSITORY}/actions/runs/42"))
            output.assert_called_once_with("check_id=77")
            command.assert_called_once()
            self.assertEqual(command.call_args.args[0], ["gh", "api", "-X", "POST",
                             f"repos/{release.REPOSITORY}/actions/runs/40/cancel"])
            command.reset_mock()
            api.reset_mock()
            live.return_value = dict(current, target="support/0.1")
            with self.assertRaisesRegex(ValueError, "candidate changed"):
                candidate.main("open")
            api.assert_not_called()
            live.side_effect = [current, dict(current, head="1"*40)]
            candidate.main("open")
            command.assert_not_called()

    def test_complete_only_the_bound_check(self):
        source = events.Events()
        source.setUp()
        event = source.select()
        changed = dict(event, target="support/0.1")
        plan = dict(execution=event, plan_attempt=1)
        digest = release.fingerprint(plan)
        receipt = dict(plan_digest=digest)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root/"plan").mkdir()
            (root/"promotion").mkdir()

            def complete(status, *, live=event, last=event, frozen=plan, evidence=receipt, foreign=None,
                         expected_digest=digest, refuse=False):
                check = dict(candidate.identity(event, expected_digest), app=dict(id=15368))
                check.update(foreign or {})
                (root/"plan/plan.json").write_text(json.dumps(frozen))
                (root/"promotion/receipt.json").write_text(json.dumps(evidence))
                env = dict(PLAN_DIGEST=expected_digest, PLANNED_EVENT=json.dumps(event), RUNNER_TEMP=tmp, CHECK_ID="77")
                with patch.dict(os.environ, env), patch("release.event_execution", side_effect=[live, last]), \
                        patch("release.api", return_value=check) as api, patch("subprocess.run") as command:
                    if refuse:
                        with self.assertRaises(ValueError):
                            candidate.main(status)
                        command.assert_not_called()
                        return
                    candidate.main(status)
                    api.assert_called_once_with("check-runs/77")
                    command.assert_called_once()
                    request = command.call_args.args[0]
                    self.assertEqual(request[:5], ["gh", "api", "--method", "PATCH",
                                                   f"repos/{release.REPOSITORY}/check-runs/77"])
                    self.assertIn("status=completed", request)
                    self.assertEqual([v for v in request if v.startswith("conclusion=")],
                                     ["conclusion=" + ("success" if status == "success" else "failure")])
                    if status == "success":
                        self.assertIn("output[summary]=" + release.fingerprint(receipt), request)

            for status in ("success", "failure", "cancelled"):
                complete(status)
            complete("success", live=changed, refuse=True)
            complete("success", last=changed, refuse=True)
            complete("success", frozen=dict(plan, plan_attempt=2), refuse=True)
            other = dict(plan, execution=changed)
            other_digest = release.fingerprint(other)
            complete("success", frozen=other, expected_digest=other_digest,
                     evidence=dict(plan_digest=other_digest), refuse=True)
            complete("success", evidence=dict(plan_digest="wrong"), refuse=True)
            for change in (dict(name="Manual"), dict(head_sha=event["head"]), dict(external_id="another"),
                           dict(app=dict(id=1))):
                with self.subTest(change=change):
                    complete("success", foreign=change, refuse=True)
