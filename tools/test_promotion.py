import json
import shutil
import pretag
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
            if "/jobs?" in path:
                return dict(total_count=0, jobs=[])
            n = int(path.split("/")[-1])
            return dict(id=42, run_attempt=n, run_started_at=f"2026-01-01T0{n}:00:00Z")
        next(job for job in jobs if job["name"].startswith("Platform")).update(started_at="2026-01-01T02:01:00Z", completed_at="2026-01-01T02:02:00Z")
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

    def test_failed_attempt_with_and_without_native_records(self):
        plan, jobs = fixture()
        event = plan["execution"]
        previous = []
        def get(path):
            if path.startswith("git/"):
                return dict(sha=event["tested"], tree=dict(sha="e"*40),
                            parents=[dict(sha=event[key]) for key in ("base", "head")])
            if "/jobs?" in path:
                return dict(total_count=len(previous), jobs=previous)
            n = int(path.split("/")[-1])
            return dict(id=42, run_attempt=n, run_started_at=f"2026-01-01T0{n}:00:00Z")

        mapped = {job["name"]: job for job in jobs}
        with tempfile.TemporaryDirectory() as tmp, patch("candidate_check.matrix_jobs", return_value=mapped):
            root = Path(tmp)/"results"
            results(plan, root)
            names = []
            for i, job in enumerate(plan["batches"][0]["include"][:2]):
                name = job["scenario"]
                label = plan["batches"][0]["title"] + " / " + plan["batches"][0]["names"][i]
                names.append(label)
                previous.append(dict(mapped[label], conclusion="failure", id=900+i))
                mapped[label].update(started_at="2026-01-01T02:01:00Z", completed_at="2026-01-01T02:02:00Z")
                first = root/f"scenario-42-1-0-{i}-{name}"
                second = root/f"scenario-42-2-0-{i}-{name}"
                second.mkdir()
                passed = json.loads((first/"result.json").read_text())
                (second/"result.json").write_text(json.dumps(dict(passed, run_attempt=2)))
                (second/"cleanup-inventory.json").write_text('{"verdict":"verified"}')
                compact(second)
                if i == 0:
                    failed = dict(passed, accepted=False, result="failure", native_cleanup="leaked")
                    (first/"result.json").write_text(json.dumps(failed))
                    (first/"cleanup-inventory.json").write_text('{"verdict":"leaked"}')
                    compact(first)
                else:
                    shutil.rmtree(first)
                    shutil.rmtree(root.parent/"records"/"native-qualification-42-1-0-1")
            receipt, rows = promotion.record(plan, 2, root, get)
            for i, name in enumerate(names):
                self.assertEqual(rows[name]["workflow_failure"], dict(id=900+i, attempt=1, verdict="failure"))
                self.assertEqual(rows[name]["attempt"], 2)
                self.assertEqual(rows[name]["native_cleanup"], "verified")
                self.assertEqual(rows[name]["scenario"], plan["batches"][0]["include"][i]["scenario"])
            original = rows[names[0]]["failure_evidence"]
            self.assertEqual(original["native_cleanup"], "leaked")
            self.assertEqual(original["qualification"], "native-qualification-42-1-0-0")
            self.assertEqual(len(original["evidence_digest"]), 64)
            self.assertEqual(rows[names[1]]["failure_evidence"], dict(native_cleanup="unobserved"))
            self.assertEqual(receipt["jobs_digest"], release.fingerprint(rows))
            with patch("builtins.print") as output:
                pretag.investigations(rows)
                for i, name in enumerate(names):
                    output.assert_any_call("Investigate", f"{name} [{rows[name]['scenario']}]", "attempt", 1, "job", 900+i,
                                           "failure", "cleanup", ("leaked", "unobserved")[i])
