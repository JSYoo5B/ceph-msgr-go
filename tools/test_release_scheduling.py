import math
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import candidate_check
import periodic
import release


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

    def test_deferred_is_not_completed(self):
        with tempfile.TemporaryDirectory() as tmp, patch("sys.argv", ["periodic", "gate"]):
            out, summary = Path(tmp)/"out", Path(tmp)/"summary"
            with patch.dict(os.environ, GITHUB_REPOSITORY="repo", GITHUB_OUTPUT=str(out),
                            GITHUB_STEP_SUMMARY=str(summary)), patch("periodic.release_active", return_value=True):
                periodic.main()
                self.assertEqual(out.read_text(), "deferred=true\n")
                self.assertIn("No coverage verdict", summary.read_text())

    def test_runner_demand(self):
        workflow = (release.planner.ROOT/release.WORKFLOW).read_text()
        self.assertIn("github.event_name }} ${{ inputs.sha", workflow)
        plan = release.build("a"*40, release.planner.load_catalog_document(), "qualify")
        sizes = [len(batch["include"]) for batch in plan["batches"]]
        self.assertIn("max-parallel: 1\n", (release.planner.ROOT/release.WORKFLOW).read_text())
        self.assertIn("max-parallel: 6\n", release.planner.NATIVE_WORKFLOW.read_text())
        self.assertNotIn("concurrency:", release.planner.NATIVE_WORKFLOW.read_text())
        waves = sum(math.ceil(n/6) for n in sizes)
        print("Native batch sizes", sizes, "serial job intervals", sum(sizes), "six-wide waves", waves)
        self.assertLess(waves, sum(sizes))
        self.assertGreater(2 * min(6, sizes[0]), 8)
        self.assertGreaterEqual(7 * min(6, sizes[0]), 40)
