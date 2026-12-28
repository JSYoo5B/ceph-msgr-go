import copy
import json
from types import SimpleNamespace
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import candidate_check
import posix_bash
import pretag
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
        self.run = dict(id=42, repository=repo, event="pull_request", path=release.WORKFLOW,
                        conclusion="success", status="completed", head_sha=event["head"], run_attempt=1,
                        display_title="candidate opened main 8 " + event["head"])
        with tempfile.TemporaryDirectory() as tmp:
            results(self.plan, Path(tmp)/"results")
            self.receipt, self.rows = promotion.record(self.plan, 1, Path(tmp)/"results", self.get)
        self.check = dict(self.jobs[0], id=900, name=candidate_check.context(event))
        self.jobs.append(self.check)
        self.note = dict(title=promotion.EVIDENCE, message=release.fingerprint(self.receipt))
        self.plan = dict(self.plan, sha=self.push, execution=dict(event, event="push", tested=self.push,
                         controller=self.push, head=self.push, run_id="72"))

    def get(self, path):
        if path.startswith("git/commits/"):
            sha = path.split("/")[-1]
            return dict(self.tested if sha == self.merge else self.commit, sha=sha)
        if "/pulls?" in path:
            return self.pulls
        if path.startswith("check-runs/900/annotations?"):
            return [dict(title="Other", message="note"), self.note]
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
                (self.commit, "parents", self.commit["parents"][:1]), (self.check, "conclusion", "failure"),
                (self.check, "name", "other"), (self.note, "message", "0"*64), (self.note, "title", "Other"),
                (self.plan["execution"], "base", "1"*40), (self.plan, "coverage_sha256", "wrong"),
                (self.jobs[0], "conclusion", "failure"), (self.receipt, "tree", "altered"),
                (next(iter(self.rows.values())), "verdict", "failure")):
            with self.subTest(key=key), patch.dict(obj, {key: change}):
                self.assertFalse(publication.decision(self.plan, self.lookup)[0])
        self.jobs.pop(0)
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
        bash = posix_bash.resolve()
        for reuse, native, platform, ok in (("verified", "skipped", "skipped", True), ("", "skipped", "skipped", False),
                                            ("", "success", "success", True), ("", "success", "cancelled", False),
                                            ("verified", "failure", "skipped", False)):
            env = dict(GITHUB_EVENT_NAME="push", PLAN="success", MODE="qualify", REUSE=reuse,
                       NATIVE=native, PLATFORM=platform)
            self.assertEqual(bash.run(gate, env).returncode == 0, ok)

    def test_pretag_rechecks_reuse_and_fresh_evidence(self):
        args = SimpleNamespace(run=72, attempt=1, target="main", sha=self.push, version="v0.2.0")
        run = dict(self.run, id=72, event="push", head_sha=self.push, head_branch="main",
                   display_title="publication " + self.push)
        rules = json.loads(release.main_rules.DEFINITION.read_text())["rules"]
        jobs = {72: []}
        def job(number, name):
            return dict(run_id=number, run_attempt=1, name=name, status="completed",
                        head_sha=self.push, conclusion="success")
        jobs[72] = [job(72, "Plan " + self.push), job(72, f"Qualification {self.push} attempt 1")]
        for number, workflow in enumerate(("ci.yml", "code.yml"), 73):
            jobs[number] = [job(number, name) for name in release.main_rules.checks(rules)
                            if release.main_rules.workflow(name) == ".github/workflows/" + workflow]

        def get(path):
            if path == "branches/main":
                return dict(name="main", protected=True, commit=dict(sha=self.push))
            if path.startswith(("git/matching-refs/", "releases?")):
                return []
            for number, workflow in enumerate(("ci.yml", "code.yml"), 73):
                if path.startswith("actions/workflows/" + workflow + "/"):
                    return dict(workflow_runs=[dict(run, id=number, path=".github/workflows/" + workflow)])
            if path.startswith("actions/workflows/release.yml/runs?"):
                return dict(workflow_runs=[dict(self.run, id=n, display_title="unrelated") for n in range(43, 143)])
            if path == "actions/runs/72":
                return run
            if path == "actions/runs/72/attempts/1":
                return dict(id=72, run_attempt=1, run_started_at="2026-01-01T01:00:00Z")
            if "/jobs?" in path and path.split("/")[2] != "42":
                records = jobs[int(path.split("/")[2])]
                start = (int(path.split("=")[-1])-1)*100
                return dict(total_count=len(records), jobs=records[start:start+100])
            return self.get(path)

        source = dict(execution=self.plan["execution"], reuse=release.fingerprint(self.receipt), source="42", attempt=1)
        evidence = [source, {}]
        def download(number, name, files, api):
            if number == 42:
                return self.receipt, self.rows
            return [self.plan] if name.startswith("qualification-plan-") else evidence

        with self.assertRaisesRegex(ValueError, "no recent matching candidate"):
            publication.resolve(self.plan, get, download)
        links, rows = pretag.verify(args, self.plan, get, download)
        for change in (dict(run_attempt=2), dict(display_title="other"), dict(id=43)):
            with patch.dict(self.run, change), self.assertRaisesRegex(ValueError, "different promotion"):
                pretag.verify(args, self.plan, get, download)
        self.assertEqual(len(links), 4)
        self.assertEqual(rows, self.rows)
        with patch.dict(source, reuse="wrong"), self.assertRaisesRegex(ValueError, "different promotion"):
            pretag.verify(args, self.plan, get, download)
        jobs[72].extend(dict(row, run_id=72, head_sha=self.push) for row in self.jobs)
        evidence[:] = [dict(self.receipt, execution=self.plan["execution"], plan_digest=release.fingerprint(self.plan)),
                       self.rows]
        self.assertEqual(len(pretag.verify(args, self.plan, get, download)[0]), 3)
        jobs[73].pop()
        with self.assertRaisesRegex(ValueError, "missing or unsuccessful"):
            pretag.verify(args, self.plan, get, download)
