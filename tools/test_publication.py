import copy
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import candidate_check
import promotion
import publication
import release
from test_candidate_check import fixture, results


class Publication(unittest.TestCase):
    def setUp(self):
        self.plan, self.jobs = fixture()
        event = self.plan["execution"]
        self.push = "f"*40
        self.merge = event["tested"]
        self.commit = dict(tree=dict(sha="e"*40), parents=[dict(sha=event[k]) for k in ("base", "head")])
        self.tested = copy.deepcopy(self.commit)
        repo = dict(full_name=release.REPOSITORY)
        self.pulls = [dict(merged_at="now", number=8, merge_commit_sha=self.push, base=dict(ref="main", repo=repo),
                           head=dict(ref="develop", sha=event["head"], repo=repo))]
        self.run = dict(id=42, repository=repo, event="workflow_run", path=release.WORKFLOW,
                        conclusion="success", status="completed", head_sha=event["controller"], run_attempt=1,
                        display_title="candidate opened main 8 " + event["head"])
        with tempfile.TemporaryDirectory() as tmp:
            results(self.plan, Path(tmp)/"results")
            self.receipt, self.rows = promotion.record(self.plan, 1, Path(tmp)/"results", self.get)
        self.check = dict(candidate_check.identity(event, self.receipt["plan_digest"]), app=dict(id=15368),
                          conclusion="success", output=dict(summary=release.fingerprint(self.receipt)))
        self.plan = dict(self.plan, sha=self.push, execution=dict(event, event="push", tested=self.push,
                         controller=self.push, head=self.push, run_id="72"))

    def get(self, path):
        if path.startswith("git/commits/"):
            sha = path.split("/")[-1]
            return dict(self.tested if sha == self.merge else self.commit, sha=sha)
        if "/pulls?" in path:
            return self.pulls
        if "/check-runs?" in path:
            return dict(check_runs=[self.check])
        if "/runs?" in path:
            return dict(workflow_runs=[self.run])
        if "/jobs?" in path:
            start = (int(path.split("=")[-1])-1)*100
            return dict(total_count=len(self.jobs), jobs=self.jobs[start:start+100])
        if "/attempts/" in path:
            return dict(id=42, run_attempt=1, run_started_at="2026-01-01T01:00:00Z")
        return self.run

    def lookup(self, plan):
        return publication.resolve(plan, self.get, lambda *args: (self.receipt, self.rows))

    def test_equivalence_or_full_fallback(self):
        self.assertEqual(publication.decision(self.plan, self.lookup)[0], release.fingerprint(self.receipt))
        for obj, key, change in (
                (self.run, "run_attempt", 2), (self.run, "conclusion", "cancelled"),
                (self.tested, "tree", dict(sha="1"*40)), (self.commit, "parents", self.commit["parents"][::-1]),
                (self.commit, "parents", self.commit["parents"][:1]), (self.check, "app", dict(id=1)),
                (self.plan["execution"], "base", "1"*40), (self.plan, "coverage_sha256", "wrong"),
                (self.jobs[0], "conclusion", "failure"), (self.receipt, "tree", "altered"),
                (next(iter(self.rows.values())), "verdict", "failure")):
            with self.subTest(key=key), patch.dict(obj, {key: change}):
                self.assertFalse(publication.decision(self.plan, self.lookup)[0])
        self.jobs.pop()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.lookup(self.plan)
        self.pulls *= 2
        with self.assertRaisesRegex(ValueError, "unique"):
            self.lookup(self.plan)
        self.pulls.clear()
        with self.assertRaisesRegex(ValueError, "unique"):
            self.lookup(self.plan)
        self.assertFalse(publication.decision(self.plan, lambda _: 1/0)[0])
        with self.assertRaisesRegex(ValueError, "expired"):
            publication.archive(42, "x", [], lambda _: dict(total_count=1, artifacts=[dict(expired=True)]))

    def test_push_gate(self):
        source = (release.planner.ROOT/release.WORKFLOW).read_text()
        gate = source.split("Require successful dispatch and every requested suite")[1].split("run: |")[1].split("\n\n")[0]
        for reuse, native, platform, ok in (("verified", "skipped", "skipped", True), ("", "skipped", "skipped", False),
                                            ("", "success", "success", True), ("", "success", "cancelled", False),
                                            ("verified", "failure", "skipped", False)):
            env = dict(GITHUB_EVENT_NAME="push", PLAN="success", MODE="qualify", REUSE=reuse,
                       NATIVE=native, PLATFORM=platform)
            self.assertEqual(subprocess.run(["bash", "-ec", gate], env=env).returncode == 0, ok)
