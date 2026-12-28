import copy
import json
from types import SimpleNamespace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import candidate_check
import pretag
import promotion
import publication
import release
from test_candidate_check import fixture, results
from test_native_verdict import evaluate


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
        self.plan = {key: value for key, value in self.plan.items() if key != "execution"} | dict(sha=self.push)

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

    def lookup(self, get=None, download=None, target="main", number=42, attempt=1):
        return publication.resolve(self.plan, target, self.push, number, attempt, get or self.get,
                                   download or (lambda *args: (self.receipt, self.rows)))

    def test_only_the_tested_merge_is_accepted(self):
        self.assertEqual(self.lookup(), (self.pulls[0]["head"]["sha"], self.receipt, self.rows))
        for obj, key, change in (
                (self.run, "run_attempt", 2), (self.run, "conclusion", "cancelled"), (self.run, "event", "push"),
                (self.run, "display_title", "other"), (self.run, "id", 43),
                (self.tested, "tree", dict(sha="1"*40)), (self.commit, "parents", self.commit["parents"][::-1]),
                (self.commit, "parents", self.commit["parents"][:1]),
                (self.commit, "parents", [dict(sha="1"*40), self.commit["parents"][1]]),
                (self.check, "conclusion", "failure"),
                (self.check, "name", "other"), (self.note, "message", "0"*64), (self.note, "title", "Other"),
                (self.plan, "coverage_sha256", "wrong"),
                (self.jobs[0], "conclusion", "failure"), (self.receipt, "tree", "altered"),
                (next(iter(self.rows.values())), "verdict", "failure")):
            with self.subTest(key=key, change=change), patch.dict(obj, {key: change}), self.assertRaises(ValueError):
                self.lookup()
        self.jobs.pop(0)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            self.lookup()
        self.pulls *= 2
        with self.assertRaisesRegex(ValueError, "unique"):
            self.lookup()
        with self.assertRaisesRegex(ValueError, "expired"):
            publication.archive(42, "x", [], lambda _: dict(total_count=1, artifacts=[dict(expired=True)]))

    def test_pretag_reads_the_promotion_and_its_code_checks(self):
        args = SimpleNamespace(run=42, attempt=1, target="main", sha=self.push, version="v0.2.0")
        head = self.pulls[0]["head"]["sha"]
        rules = json.loads(release.main_rules.DEFINITION.read_text())["rules"]
        runs, jobs = {}, {}
        for number, workflow in enumerate(("ci.yml", "code.yml"), 73):
            path = ".github/workflows/" + workflow
            runs[workflow] = dict(self.run, id=number, path=path, display_title="PR 8 into main")
            jobs[number] = [dict(run_id=number, run_attempt=1, name=name, status="completed", head_sha=head,
                                 conclusion="success")
                            for name in release.main_rules.checks(rules) if release.main_rules.workflow(name) == path]

        def get(path):
            if path == "branches/main":
                return dict(name="main", protected=True, commit=dict(sha=self.push))
            if path.startswith(("git/matching-refs/", "releases?")):
                return []
            for workflow, run in runs.items():
                if path.startswith(f"actions/workflows/{workflow}/"):
                    self.assertIn(f"event=pull_request&head_sha={head}&", path)
                    return dict(workflow_runs=[run])
            if "/jobs?" in path and path.split("/")[2] != "42":
                records = jobs[int(path.split("/")[2])]
                start = (int(path.split("=")[-1])-1)*100
                return dict(total_count=len(records), jobs=records[start:start+100])
            return self.get(path)

        def verify():
            return pretag.verify(args, self.plan, get, lambda *_: (self.receipt, self.rows))
        links, rows = verify()
        self.assertEqual((len(links), rows), (3, self.rows))
        # Another PR can offer the same commit, and the API links neither run to its PR.
        for change in (dict(event="workflow_dispatch"), dict(display_title="PR 9 into main"),
                       dict(display_title="PR 8 into develop"), dict(display_title="PR 88 into main")):
            with self.subTest(change=change), patch.dict(runs["ci.yml"], change), \
                    self.assertRaisesRegex(ValueError, "missing code checks"):
                verify()
        for workflow in runs:
            source = (release.planner.ROOT / ".github/workflows" / workflow).read_text()
            name = source.split("run-name: ${{ ")[1].split(" }}\n")[0]
            github = dict(event_name="pull_request", base_ref="main", event=dict(number=8))
            self.assertEqual(evaluate(name, dict(github=github)), runs[workflow]["display_title"])
        jobs[73].pop()
        with self.assertRaisesRegex(ValueError, "missing or unsuccessful"):
            verify()
