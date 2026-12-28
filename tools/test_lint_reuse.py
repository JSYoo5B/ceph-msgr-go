import ast
import contextlib
import copy
import io
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

import lint_reuse as reuse
import publication
import release
from test_workflow_toolchains import jobs, steps

HEAD, MERGE, TREE, OTHER = "4" * 40, "e" * 40, "8" * 40, "9" * 40
GO = "go version go1.27.5 linux/amd64"
RUN, ATTEMPT = 700, 1
LISTING = f"actions/workflows/code.yml/runs?event=push&branch=develop&head_sha={HEAD}&per_page=100"


def job(module, **changes):
    return dict(dict(id=10 + reuse.MODULES.index(module), name=reuse.check(module), run_id=RUN, run_attempt=ATTEMPT,
                     head_sha=HEAD, status="completed", conclusion="success",
                     steps=[dict(name="Lint module", conclusion="success")]), **changes)


class GitHub:
    """A develop push and its promotion. sleep() advances to the next state."""

    def __init__(self):
        self.payload = dict(pull_request=dict(
            base=dict(ref="main", repo=dict(full_name=release.REPOSITORY)),
            head=dict(ref="develop", sha=HEAD, repo=dict(full_name=release.REPOSITORY))))
        self.trees = {HEAD: TREE, MERGE: TREE}
        self.run = dict(id=RUN, path=reuse.WORKFLOW, event="push", head_branch="develop", head_sha=HEAD,
                        run_attempt=ATTEMPT, status="in_progress", repository=dict(full_name=release.REPOSITORY),
                        head_repository=dict(full_name=release.REPOSITORY))
        self.runs = [self.run]
        self.jobs = [job(module) for module in reuse.MODULES]
        self.receipt = reuse.identity(RUN, ATTEMPT, ".", HEAD, TREE, GO)
        self.artifact = "lint-0"
        self.now, self.later = 0, []

    def get(self, path):
        if path.startswith("git/commits/"):
            sha = path.rsplit("/", 1)[1]
            return dict(sha=sha, tree=dict(sha=self.trees[sha]), parents=[])
        if path == LISTING:
            return dict(workflow_runs=copy.deepcopy(self.runs))
        if path == f"actions/runs/{RUN}":
            return copy.deepcopy(self.run)
        if path.startswith(f"actions/runs/{RUN}/attempts/{self.run['run_attempt']}/jobs?"):
            return dict(total_count=len(self.jobs), jobs=copy.deepcopy(self.jobs))
        raise AssertionError(path)

    def download(self, run, name, files, get):
        assert (run, name, files) == (RUN, self.artifact, ["lint.json", "receipt.json"])
        return [{}, self.receipt]

    def sleep(self, seconds):
        self.now += seconds
        if self.later:
            self.later.pop(0)()

    def locate(self):
        return reuse.locate(self.payload, MERGE, self.get, lambda: self.now, self.sleep)

    def verify(self, module=".", tree=TREE, go=GO):
        return reuse.verify(self.payload, tree, go, RUN, module, self.get, self.download,
                            lambda: self.now, self.sleep)


class LocateTest(unittest.TestCase):
    def setUp(self):
        self.github = GitHub()

    def refused(self, message):
        with self.assertRaisesRegex(ValueError, message):
            self.github.locate()

    def test_running_push_is_found_without_waiting_for_its_result(self):
        for state in self.github.jobs:
            state.update(status="in_progress", conclusion=None)
        self.assertEqual(self.github.locate(), RUN)
        self.assertEqual(self.github.now, 0)

    def test_events_arriving_together_wait_for_the_push_lint_jobs(self):
        ready = self.github.jobs
        self.github.runs, self.github.jobs = [], [dict(name="Quality / Change plan")]
        self.github.later = [lambda: self.github.runs.append(self.github.run),
                             lambda: setattr(self.github, "jobs", ready[:2]),
                             lambda: setattr(self.github, "jobs", ready)]
        self.assertEqual(self.github.locate(), RUN)
        self.assertEqual(self.github.now, 3 * reuse.POLL_SECONDS)

    def test_different_merge_tree_does_not_wait(self):
        self.github.trees[MERGE] = OTHER
        self.github.runs = []
        self.refused("different merge tree")
        self.assertEqual(self.github.now, 0)

    def test_unavailable_push(self):
        self.github.runs = []
        self.refused("no source lint in time")
        self.assertEqual(self.github.now, reuse.LOCATE_SECONDS)
        self.github = GitHub()
        self.github.jobs = []
        self.github.run["status"] = "completed"
        self.refused("no lint jobs")
        self.github = GitHub()
        self.github.runs *= 2
        self.refused("ambiguous")

    def test_foreign_run(self):
        for change in (dict(event="schedule"), dict(head_branch="main"), dict(head_sha=OTHER), dict(path="other.yml"),
                       dict(head_repository=dict(full_name="fork/ceph-msgr-go"))):
            with self.subTest(change=change):
                self.github = GitHub()
                self.github.run.update(change)
                self.refused("foreign source run")

    def test_only_a_promotion_may_reuse(self):
        for side, change in (("base", dict(ref="develop")), ("base", dict(ref="support/0.1")),
                             ("head", dict(ref="fix/topic")), ("head", dict(repo=dict(full_name="fork/ceph-msgr-go")))):
            with self.subTest(side=side, change=change):
                self.github = GitHub()
                self.github.payload["pull_request"][side].update(change)
                with self.assertRaises(ValueError):
                    self.github.locate()
                with self.assertRaises(ValueError):
                    self.github.verify()


class VerifyTest(unittest.TestCase):
    def setUp(self):
        self.github = GitHub()

    def refused(self, message, **inputs):
        with self.assertRaisesRegex(ValueError, message):
            self.github.verify(**inputs)

    def test_every_module_names_its_source(self):
        for index, module in enumerate(reuse.MODULES):
            with self.subTest(module=module):
                self.github.artifact = f"lint-{index}"
                self.github.receipt = reuse.identity(RUN, ATTEMPT, module, HEAD, TREE, GO)
                receipt, source = self.github.verify(module)
                self.assertEqual((receipt["run"], receipt["attempt"], source), (RUN, ATTEMPT, 10 + index))

    def test_only_success_supplies_a_pass(self):
        for conclusion in ("failure", "cancelled", "skipped", "timed_out", "neutral", "action_required", None):
            with self.subTest(conclusion=conclusion):
                self.github.jobs[0]["conclusion"] = conclusion
                self.refused("did not succeed")
        self.github.jobs[0] = job(".", steps=[dict(name="Lint module", conclusion="skipped")])
        self.refused("did not lint")
        self.github.jobs[0] = job(".", steps=[])
        self.refused("did not lint")

    def test_missing_or_ambiguous_job(self):
        original = self.github.jobs
        for found in (original[1:], original + original[:1]):
            self.github.jobs = found
            self.refused("missing or ambiguous source job")
        self.github.jobs = [job(".", head_sha=OTHER)]
        self.refused("foreign source job")

    def test_status_may_trail_the_concurrency_group(self):
        self.github.jobs[0].update(status="in_progress", conclusion=None)
        self.github.later = [lambda: self.github.jobs[0].update(status="completed", conclusion="success")]
        self.assertEqual(self.github.verify()[1], 10)
        self.github.jobs[0].update(status="in_progress", conclusion=None)
        self.refused("did not succeed")
        self.assertLessEqual(self.github.now, reuse.POLL_SECONDS + reuse.SETTLE_SECONDS)

    def test_superseded_attempt(self):
        # A new attempt lists the carried job, whose receipt names attempt 1.
        self.github.run["run_attempt"] = 2
        self.github.jobs[0]["run_attempt"] = 2
        self.refused("different lint inputs")
        self.github = GitHub()
        download = self.github.download

        def restart(*args):
            self.github.run["run_attempt"] = 2
            return download(*args)
        self.github.download = restart
        self.refused("source run restarted")

    def test_changed_inputs(self):
        self.refused("different lint inputs", tree=OTHER)
        self.refused("different lint inputs", go=GO.replace("1.27.5", "1.27.6"))
        self.refused("different lint inputs", go="")
        for change in (dict(check="Lint (tools/quality)"), dict(commit=OTHER), dict(run=RUN + 1), dict(version=2)):
            with self.subTest(change=change):
                self.github.receipt = dict(reuse.identity(RUN, ATTEMPT, ".", HEAD, TREE, GO), **change)
                self.refused("different lint inputs")

    def test_unavailable_artifact(self):
        expired = dict(id=1, name="lint-0", expired=True)
        for found in ([], [expired], [expired, expired]):
            with self.subTest(found=found):
                def get(path):
                    if "/artifacts?" in path:
                        return dict(total_count=len(found), artifacts=found)
                    return self.github.get(path)
                with self.assertRaisesRegex(ValueError, "evidence"):
                    reuse.verify(self.github.payload, TREE, GO, RUN, ".", get, publication.archive)


class CommandTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.github = GitHub()
        (self.root / "event.json").write_text(json.dumps(self.github.payload))
        environment = dict(RUNNER_TEMP=temp.name, GITHUB_EVENT_PATH=str(self.root / "event.json"), GITHUB_SHA=MERGE,
                           GITHUB_OUTPUT=str(self.root / "output"), GITHUB_STEP_SUMMARY=str(self.root / "summary"),
                           GITHUB_RUN_ID=str(RUN), GITHUB_RUN_ATTEMPT=str(ATTEMPT))
        for item in (patch.dict(os.environ, environment), patch.object(reuse, "toolchain", return_value=GO),
                     patch.object(reuse, "git", side_effect=lambda name: TREE if "tree" in name else HEAD)):
            item.start()
            self.addCleanup(item.stop)

    def command(self, *arguments):
        text = io.StringIO()
        with patch("sys.argv", ["lint_reuse.py", *arguments]), contextlib.redirect_stdout(text):
            reuse.main()
        output = self.root / "output"
        return text.getvalue(), output.read_text() if output.exists() else ""

    def verify(self, result):
        with patch.object(reuse, "verify", **result):
            return self.command("verify", ".", "--run", str(RUN), "--go", GO)

    def test_recorded_receipt_is_the_one_verified(self):
        self.command("record", ".")
        self.github.receipt = json.loads((self.root / "receipt.json").read_text())
        self.assertEqual(self.github.verify()[0], self.github.receipt)

    def test_reuse_is_traceable(self):
        text, output = self.verify(dict(return_value=(self.github.receipt, 10)))
        self.assertEqual(output, "reused=true\n")
        self.assertEqual(json.loads((self.root / "receipt.json").read_text()), dict(reused=self.github.receipt, job=10))
        for report in (text, (self.root / "summary").read_text()):
            self.assertIn(f"/actions/runs/{RUN}/attempts/{ATTEMPT}", report)
            self.assertIn("job 10", report)

    def test_any_failure_lints_independently(self):
        for error in (ValueError("expired\n::error::evidence"), KeyError("jobs"), release.ServerError("HTTP 502"), OSError()):
            with self.subTest(error=error):
                text, output = self.verify(dict(side_effect=error))
                self.assertTrue(text.startswith("Lint independently: "))
                self.assertEqual((text.count("\n"), output), (1, ""))
                self.assertFalse((self.root / "receipt.json").exists())
                with patch.object(reuse, "locate", side_effect=error):
                    self.assertEqual(self.command("locate")[1], "")

    def test_locate_reports_the_run_and_current_toolchain(self):
        with patch.object(reuse, "locate", return_value=RUN):
            self.assertEqual(self.command("locate")[1], f"run={RUN}\ngo={GO}\n")


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        text = (Path(__file__).resolve().parent.parent / reuse.WORKFLOW).read_text()
        self.jobs = dict(jobs(text))
        self.lint = self.jobs["lint"]

    def test_receipt_index_follows_the_matrix(self):
        modules = re.search(r"(?m)^        module: (\[.*\])$", self.lint)[1]
        self.assertEqual(tuple(ast.literal_eval(modules)), reuse.MODULES)
        self.assertIn("name: lint-${{ strategy.job-index }}\n", self.lint)

    def test_every_lint_step_runs_unless_this_job_verified_reuse(self):
        condition = "        if: steps.reuse.outputs.reused != 'true'\n"
        checkout, verify, *work, save, preserve = steps(self.lint)
        self.assertIn("actions/checkout@", checkout)
        self.assertIn("        id: reuse\n", verify)
        self.assertEqual([step.count(condition) for step in work], [1] * 5)
        self.assertIn("lint_reuse.py record", work[-1])
        self.assertIn("steps.go_cache.outputs.writable == 'true'", save)
        self.assertIn("if: ${{ always() }}", preserve)

    def test_only_promotions_look_for_a_source(self):
        header = self.jobs["lint-source"].split("    steps:\n")[0]
        for part in ("github.event_name == 'pull_request'", "github.base_ref == 'main'", "github.head_ref == 'develop'",
                     "github.event.pull_request.head.repo.full_name == github.repository"):
            self.assertIn(part, header)
        self.assertNotIn("||", header)
        self.assertNotIn("write", header + self.lint.split("    steps:\n")[0].replace("also write", ""))

    def test_promotion_shares_only_the_source_group(self):
        self.assertIn("      group: lint-${{ needs.lint-source.outputs.run || github.run_id }}-${{ matrix.module }}\n"
                      "      cancel-in-progress: false\n", self.lint)


if __name__ == "__main__":
    unittest.main()
