import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import promotion
import release
from test_candidate_check import compact, fixture, results


class Receipt(unittest.TestCase):
    def test_carried_jobs_retry_and_fresh_plan(self):
        plan, jobs = fixture()
        event = plan["execution"]
        def get(path):
            if path.startswith("git/"):
                return dict(sha=event["tested"], tree=dict(sha="e"*40),
                            parents=[dict(sha=event[key]) for key in ("base", "head")])
            n = int(path.split("/")[-1])
            return dict(id=42, run_attempt=n, run_started_at=f"2026-01-01T0{n}:00:00Z")
        jobs[-1].update(started_at="2026-01-01T02:01:00Z", completed_at="2026-01-01T02:02:00Z")
        with tempfile.TemporaryDirectory() as tmp, patch("candidate_check.matrix_jobs",
                return_value={job["name"]: job for job in jobs}):
            root = Path(tmp)/"results"
            folder = results(plan, root)
            retry = folder/"release-retry.json"
            retry.write_text('{"passed_on_retry":true,"failed":[["api","TestExample"]]}')
            compact(folder)
            receipt, rows = promotion.record(plan, 2, root, get)
            self.assertEqual({row["attempt"] for row in rows.values()}, {1, 2})
            self.assertTrue(any(row.get("failed") for row in rows.values()))
            promotion.save(root/"compact", receipt, rows)
            self.assertEqual(release.fingerprint(json.loads((root/"compact/jobs.json").read_text())), receipt["jobs_digest"])
            with self.assertRaises(ValueError):
                promotion.record(dict(plan, plan_attempt=2), 2, root, get)
            retry.write_text('{"passed_on_retry":false,"failed":[]}')
            with self.assertRaises(ValueError):
                promotion.record(plan, 2, root, get)
            retry.unlink()
            result = folder/"result.json"
            result.write_text(json.dumps(dict(json.loads(result.read_text()), run_attempt=2)))
            with self.assertRaises(ValueError):
                promotion.record(plan, 2, root, get)
            result.unlink()
            with self.assertRaises(FileNotFoundError):
                promotion.record(plan, 2, root, get)
