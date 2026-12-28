import json
import os
import re
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import periodic
import release
from test_native_verdict import evaluate, job_condition, job_slice, truthy


class Scheduling(unittest.TestCase):
    def test_old_and_queued_automatic_runs(self):
        for kind, title in (("pull_request", "candidate synchronize main 8"),
                            ("workflow_run", "candidate edited support/0.1 8"), ("push", "publication"),
                            ("workflow_dispatch", "qualify")):
            for status in ("requested", "waiting", "pending", "queued", "in_progress", "completed"):
                run = dict(event=kind, id=7, run_attempt=3, status=status, path=release.WORKFLOW,
                           display_title=title + " " + "a"*40)
                def pages(url, key):
                    return [run] if "status=" + status in url else []
                with patch("periodic.pages", pages):
                    self.assertEqual(periodic.release_active("repo"), status != "completed")
        self.assertFalse(periodic.candidate_run(dict(event="workflow_run", display_title="candidate text main 8 " + "a"*40)))

    def test_old_unmarked_rerun_before_matrix_appears(self):
        for event in ("workflow_run", "push"):
            for status in ("queued", "in_progress"):
                run = dict(event=event, id=2, run_attempt=3, status=status, created_at="2020-01-01T00:00:00Z")
                matrix = dict(name="OSD / row", conclusion="failure", run_attempt=1)

                def response(command, timeout):
                    url = command[-1]
                    self.assertNotIn("created=", url)
                    if "/jobs?" in url:
                        if "filter=all" not in url:
                            return '{"jobs":[]}'
                        jobs = [dict(name="Plan", conclusion="success")]*100 if url.endswith("&page=1") else [matrix]
                        return json.dumps(dict(jobs=jobs))
                    return json.dumps(dict(workflow_runs=[run] if f"status={status}&" in url else []))

                with patch("periodic.subprocess.check_output", response):
                    self.assertTrue(periodic.release_active("repo"))
                    matrix["conclusion"] = "skipped"
                    self.assertFalse(periodic.release_active("repo"))

    def test_deferred_is_not_completed(self):
        with tempfile.TemporaryDirectory() as tmp, patch("sys.argv", ["periodic", "gate"]):
            out, summary = Path(tmp)/"out", Path(tmp)/"summary"
            with patch.dict(os.environ, GITHUB_REPOSITORY="repo", GITHUB_OUTPUT=str(out),
                            GITHUB_STEP_SUMMARY=str(summary)), patch("periodic.release_active", return_value=True):
                periodic.main()
                self.assertEqual(out.read_text(), "deferred=true\n")
                self.assertIn("No coverage verdict", summary.read_text())

        workflow = release.planner.NATIVE_WORKFLOW.with_name("periodic.yml").read_text()
        for deferred in ("true", ""):
            context = dict(github=dict(event_name="schedule", ref="refs/heads/main",
                                       event=dict(repository=dict(default_branch="main"))),
                           needs=dict(plan=dict(result="success", outputs=dict(deferred=deferred,
                                           native="" if deferred else "true"))))
            for job in ("ceph", "checks", "summary", "history"):
                condition = job_condition(workflow, job)
                self.assertEqual(truthy(evaluate(condition, context)), not deferred, job)
        with patch("sys.argv", ["periodic", "guard"]), patch.dict(os.environ, GITHUB_REPOSITORY="repo"), \
                patch("periodic.release_active", return_value=True), self.assertRaisesRegex(SystemExit, "Retry"):
            periodic.main()

    def test_runner_demand(self):
        workflow = (release.planner.ROOT/release.WORKFLOW).read_text()
        self.assertIn("github.event_name }} ${{ inputs.sha", workflow)
        plan = release.build("a"*40, release.planner.load_catalog_document(), "qualify")
        self.assertIn("max-parallel: ${{ inputs.max_parallel }}\n", release.planner.NATIVE_WORKFLOW.read_text())
        self.assertNotIn("concurrency:", release.planner.NATIVE_WORKFLOW.read_text())
        # All areas run at once, so their shares add up.
        self.assertNotIn("max-parallel", job_slice(workflow, "native"))
        native = sum(batch["max_parallel"] for batch in plan["batches"])
        # Planning and summary bracket the matrices.
        self.assertCountEqual(re.findall(r"^  ([a-z-]+):$", workflow.split("\njobs:\n")[1], re.M),
                              ["plan", "native", "platform", "summary"])
        self.assertIn("needs: [plan, native, platform]", job_slice(workflow, "summary"))
        platform = len(release.platform_names(release.planner.CHECKS_WORKFLOW.read_text()))
        peak = native + platform
        print("Platform jobs", platform, "native", native, "remaining of 40", 40 - peak)
        self.assertGreaterEqual(40 - peak, 8)
