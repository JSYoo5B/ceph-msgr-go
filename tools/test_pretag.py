from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pretag
import release


class PreTag(unittest.TestCase):
    def test_dry_runs_and_tag_conflicts(self):
        for branch, version in (("main", "v0.2.0"), ("support/0.1", "v0.1.1")):
            args = SimpleNamespace(target=branch, version=version, sha="a"*40, registered=["support/0.1"])
            tip = dict(name=branch, protected=True, commit=dict(sha=args.sha))
            tags = []
            draft = dict(tag_name=version, draft=True, target_commitish=args.sha)
            def get(path):
                return tip if path.startswith("branches/") else tags if path.startswith("git/") else [draft]
            pretag.destination(args, get)
            for obj, change in ((tip, dict(protected=False)), (tip, dict(commit=dict(sha="b"*40))),
                                (draft, dict(target_commitish=branch)), (draft, dict(draft=False))):
                with patch.dict(obj, change), self.assertRaises(ValueError):
                    pretag.destination(args, get)
            tags.append(dict(ref="refs/tags/" + version))
            with self.assertRaisesRegex(ValueError, "tag already"):
                pretag.destination(args, get)

    def test_push_only(self):
        run = dict(id=7, run_attempt=2, head_sha="a"*40, event="pull_request", path=release.WORKFLOW,
                   repository=dict(full_name=release.REPOSITORY), status="completed", conclusion="success")
        args = SimpleNamespace(run=7, attempt=2)
        with patch("pretag.destination"), self.assertRaises(ValueError):
            pretag.verify(args, {}, lambda _: run)
        job = dict(name="build", status="completed", conclusion="success", run_attempt=2,
                   run_id=7, head_sha=run["head_sha"])
        pretag.require_jobs([job], run, {"build"})
        for jobs in ([], [job, job], [dict(job, conclusion="skipped")], [dict(job, run_attempt=1)]):
            with self.assertRaises(ValueError):
                pretag.require_jobs(jobs, run, {"build"})
