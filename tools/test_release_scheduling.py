import json
import math
import os
import re
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import candidate_check
import periodic
import release
from test_native_verdict import evaluate, job_condition, job_slice, truthy


class Scheduling(unittest.TestCase):
    def test_old_and_queued_automatic_runs(self):
        for kind, title in (("workflow_run", "candidate synchronize main 8"),
                            ("workflow_run", "candidate edited support/0.1 8"), ("push", "publication"),
                            ("workflow_dispatch", "qualify")):
            for status in ("requested", "waiting", "pending", "queued", "in_progress", "completed"):
                run = dict(event=kind, id=7, run_attempt=3, status=status, path=release.WORKFLOW,
                           display_title=title + " " + "a"*40)
                def pages(url, key):
                    return [run] if "status=" + status in url else []
                with patch("periodic.pages", pages):
                    self.assertEqual(periodic.release_active("repo"), status != "completed")
                current = dict(run_id="8", pull=8, head="b"*40)
                self.assertEqual(candidate_check.obsolete(run, current),
                                 kind == "workflow_run" and status != "completed")
                for change in (dict(run_id="6"), dict(pull=9), dict(head="a"*40)):
                    self.assertFalse(candidate_check.obsolete(run, current | change))
        self.assertFalse(periodic.candidate_run(dict(event="workflow_run", display_title="candidate text main 8 " + "a"*40)))

    def test_old_unmarked_rerun_before_matrix_appears(self):
        for event in ("workflow_run", "push"):
            for status in ("queued", "in_progress"):
                run = dict(event=event, id=2, run_attempt=3, status=status, created_at="2020-01-01T00:00:00Z")
                matrix = dict(name="Native (0) / row", conclusion="failure", run_attempt=1)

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

    def test_cancel_once_across_queue_transition(self):
        event = dict(run_id="8", pull=8, head="b"*40)
        old = dict(event="workflow_run", id=7, run_attempt=2, path=release.WORKFLOW,
                   display_title="candidate synchronize main 8 " + "a"*40)

        def pages(url, key):
            if "status=queued" in url:
                return [dict(old, status="queued")]
            if "status=in_progress" in url:
                return [dict(old, status="in_progress", id=n) for n in (7, 6)]
            return []

        with patch("periodic.pages", pages), patch("release.event_execution", return_value=event), \
                patch("candidate_check.subprocess.run") as post:
            candidate_check.cancel_previous(event)
            self.assertEqual([c.args[0][-1].split("/")[-2] for c in post.call_args_list], ["7", "6"])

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
        sizes = [len(batch["include"]) for batch in plan["batches"]]
        self.assertNotIn("concurrency:", workflow)
        self.assertIn("max-parallel: 1\n", job_slice(workflow, "native"))
        self.assertIn("max-parallel: 6\n", release.planner.NATIVE_WORKFLOW.read_text())
        self.assertNotIn("concurrency:", release.planner.NATIVE_WORKFLOW.read_text())
        waves = sum(math.ceil(n/6) for n in sizes)
        print("Native batch sizes", sizes, "serial job intervals", sum(sizes), "six-wide waves", waves)
        self.assertLess(waves, sum(sizes))
        # Planning and summary bracket the matrices. Only the promotion
        # check can overlap them in the controller.
        self.assertCountEqual(re.findall(r"^  ([a-z-]+):$", workflow.split("\njobs:\n")[1], re.M),
                              ["plan", "native", "platform", "candidate", "summary"])
        self.assertIn("needs: [plan, native, platform, candidate]", job_slice(workflow, "summary"))
        platform = len(release.platform_names(release.planner.CHECKS_WORKFLOW.read_text()))
        peak = max(min(6, size) for size in sizes) + platform
        for event in ("push", "workflow_dispatch", "workflow_run"):
            context = dict(github=dict(event_name=event), needs=dict(plan=dict(outputs=dict(stage="full"))))
            check = truthy(evaluate(job_condition(workflow, "candidate"), context))
            demand = peak + check
            print(event, "platform jobs", platform, "peak demand", demand, "remaining of 40", 40 - demand)
            self.assertGreaterEqual(40 - demand, 8)
        # Equal-duration first wave. Account for peers already running,
        # without assigning slots or assuming a particular GitHub queue order.
        for runs, peers, started, spare, waiting in ((2, 0, 12, 28, 0), (7, 0, 40, 0, 2), (7, 8, 32, 0, 10)):
            demand = runs * min(6, sizes[0])
            admitted = min(demand, 40 - peers)
            observed = admitted, 40 - peers - admitted, demand - admitted
            print("Runs", runs, "occupied by peers", peers, "started/free/waiting", observed)
            self.assertEqual(observed, (started, spare, waiting))
