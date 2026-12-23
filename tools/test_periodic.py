import json
import random
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import periodic
import scenario_plan as plan

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"


class PeriodicTests(unittest.TestCase):
    def test_draw_balances_observations_and_preserves_a_random_share(self):
        ids = [str(n) for n in range(100)]
        counts = {name: 7 for name in ids[8:]}
        draws = [periodic.sample(ids, counts, random.Random(seed)) for seed in range(4)]
        for draw in draws:
            self.assertEqual(len(draw), 21)
            self.assertEqual(len(set(draw)), 21)
            self.assertEqual(set(draw[:8]), set(ids[:8]))
        self.assertNotEqual(set(draws[0]), set(draws[1]))
        self.assertCountEqual(periodic.sample(ids[:6], {}, random.Random(7)), ids[:6])
        with self.assertRaises(ValueError):
            periodic.sample([], {}, random.Random(0))

    def test_catalog_draw_uses_default_rows_and_every_platform_suite(self):
        doc = plan.load_catalog_document()
        eligible, _ = plan.select(doc["scenarios"], ["all"])
        manual, _ = plan.select(doc["scenarios"] + plan.fixed_entries(doc), ["all"])
        self.assertEqual(manual, eligible + plan.fixed_entries(doc))
        ids = periodic.sample([r["id"] for r in eligible], {}, random.Random("run"))
        entries, _ = plan.select(doc["scenarios"] + plan.fixed_entries(doc), ids + ["group:checks"])
        frozen = plan.dispatch(plan.matrix(entries, plan.plan_sources()))
        self.assertFalse(plan.batch_problems(frozen))
        self.assertCountEqual([r for job in plan.dispatched_jobs(frozen) for r in plan.job_rows(job)], ids)
        self.assertCountEqual(frozen["fixed"], [job["id"] for job in doc["fixed_jobs"]])
        self.assertFalse(any(plan.long_row_minutes(r["params"]) for r in eligible))

    @patch("periodic.subprocess.check_output")
    def test_release_queries_do_not_filter_out_old_reruns(self, api):
        for active in ("queued", "in_progress", "waiting", None):
            urls = []

            def runs(command, timeout):
                url = command[-1]
                urls.append(url)
                runs = [{"event": "workflow_dispatch"}] if f"status={active}&" in url else []
                return json.dumps({"workflow_runs": runs})

            api.side_effect = runs
            self.assertEqual(periodic.release_active("example/module"), active is not None)
            self.assertTrue(all("/workflows/release.yml/runs?status=" in url and "created" not in url
                                for url in urls))
        api.side_effect = subprocess.CalledProcessError(1, "gh")
        with self.assertRaises(subprocess.CalledProcessError):
            periodic.release_active("example/module")

    @patch("periodic.subprocess.check_output")
    def test_edit_and_plan_only_do_not_defer_a_sample(self, api):
        runs = [dict(id=1, event="pull_request_target"), dict(id=2, event="push")]
        jobs = {1: [], 2: [dict(name="Plan 123", conclusion="success"),
                           dict(name="Platform / unit", conclusion="skipped")]}

        def response(command, timeout):
            url = command[-1]
            if "/jobs?" in url:
                return json.dumps({"jobs": jobs[int(url.split("/runs/")[1].split("/")[0])]})
            return json.dumps({"workflow_runs": runs if "status=in_progress&" in url else []})

        api.side_effect = response
        self.assertFalse(periodic.release_active("example/module"))
        jobs[1].append(dict(name="Plan 123", conclusion="skipped"))
        self.assertFalse(periodic.release_active("example/module"))
        for name in ("Native (0) / mon-mgr.aes256k.ip4", "Native (0) / capacity / allocate", "Platform / unit"):
            jobs[2] = [dict(name=name, conclusion=None)]
            self.assertTrue(periodic.release_active("example/module"))
        runs.append(dict(id=3, event="workflow_dispatch"))
        jobs[2] = []
        self.assertTrue(periodic.release_active("example/module"))

    def test_only_first_attempt_draws_and_uploads(self):
        workflow = (WORKFLOWS / "periodic.yml").read_text()
        planner = workflow.split("\n  ceph:\n")[0]
        self.assertIn("if: github.run_attempt != '1'", planner)
        self.assertEqual(planner.count("name: native-plan-${{ github.run_id }}"), 2)
        self.assertNotIn("overwrite:", planner)
        prepare, writer = planner.split("\n  plan:\n")
        self.assertEqual(prepare.count("if: github.run_attempt == '1'"), 3)
        self.assertIn("needs: prepare", writer)
        self.assertIn("Download the initial selection\n        if: github.run_attempt == '1'", writer)
        self.assertIn("Persist the selection before dispatch or deferral\n        if: github.run_attempt == '1'", writer)
        self.assertLess(writer.index("periodic_plan.py freeze"), writer.index("periodic.py gate"))
        recovery = writer.split("if: github.run_attempt != '1'")[1].split("      - name:")[0]
        self.assertIn("periodic_plan.py recover", recovery)
        self.assertNotIn("download-artifact", recovery)
        for job in ("summary", "history"):
            body = workflow.split(f"\n  {job}:\n")[1].split("\n  history:\n")[0]
            self.assertNotIn("name: native-plan-", body)
            self.assertIn("periodic_plan.py recover", body)
            self.assertIn("EXPECTED_PLAN_DIGEST: ${{ needs.plan.outputs.digest }}", body)
        self.assertIn("github.event_name == 'workflow_dispatch'\n        run: python3 tools/scenario_plan.py plan --select all", planner)
        self.assertIn("id: release\n        if: github.event_name == 'schedule'", planner)
        self.assertIn("id: plan\n        if: steps.release.outputs.deferred != 'true'", planner)
        self.assertIn("python3 tools/periodic.py gate", planner)
        self.assertEqual(workflow.count("yield_to_release: ${{ github.event_name == 'schedule' }}"), 2)
        for name, count in (("native-scenarios", 1), ("platform-checks", 2)):
            child = (WORKFLOWS / (name + ".yml")).read_text()
            self.assertEqual(child.count("tools/periodic.py guard"), 2 * count)
