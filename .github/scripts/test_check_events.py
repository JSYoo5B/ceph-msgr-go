"""Keep pull requests bound to the current target and isolate unrelated runs."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1] / "workflows"


class CheckEvents(unittest.TestCase):
    def test_reopen_repeats_every_collection(self):
        for workflow in ("ci", "code", "structural-collect", "benchmark-collect"):
            source = (ROOT / (workflow + ".yml")).read_text()
            with self.subTest(workflow=workflow):
                trigger = source.split("on:\n  pull_request:\n")[1].split("\n  workflow_dispatch:")[0]
                self.assertIn("    types: [opened, synchronize, reopened]\n", trigger + "\n")

    def test_a_promotion_starts_its_checks_and_the_release_matrix(self):
        started = set()
        for path in ROOT.glob("*.yml"):
            if trigger := re.search(r"(?m)^  pull_request:\n((?:    .*\n)*)", path.read_text()):
                ignored = re.search(r"    branches-ignore: \[(.*)\]", trigger[1])
                if not ignored or "main" not in ignored[1].split(", "):
                    started.add(path.stem)
        # PR target only signals an edited base and tests nothing.
        self.assertEqual(started, {"ci", "code", "release", "pr-target"})
        self.assertIn("  pull_request:\n    types: [edited]\n", (ROOT / "pr-target.yml").read_text())

    def test_checks_depend_on_no_other_job(self):
        for workflow, jobs in (("ci", ("basic", "fixture-static")),
                               ("code", ("lint", "tooling", "vulnerabilities"))):
            source = (ROOT / (workflow + ".yml")).read_text()
            for job in jobs:
                with self.subTest(job=job):
                    body = source.split("\n  " + job + ":\n", 1)[1].split("    steps:\n", 1)[0]
                    self.assertNotIn("    needs:", body)
                    self.assertNotIn("    if:", body)

    def test_event_isolation_and_independent_manual_runs(self):
        source = (ROOT / "ci.yml").read_text()
        self.assertIn("concurrency:\n  group: basic-${{ github.event_name }}-"
                      "${{ github.event.pull_request.number || github.run_id }}",
                      source)
        self.assertIn("  cancel-in-progress: true", source)

    def test_no_edit_run_or_edit_queue(self):
        for workflow in ("ci", "code", "native-baseline", "native-arm64", "native-extended", "structural-collect", "benchmark-collect"):
            with self.subTest(workflow=workflow):
                source = (ROOT / (workflow + ".yml")).read_text()
                group = source.split("concurrency:\n  group: ", 1)[1].splitlines()[0]
                self.assertIn("github.event.pull_request.number", group)
                self.assertIn("types: [opened, synchronize, reopened]", source)
                self.assertNotIn("edited", source)
                self.assertNotIn("-edit-", group)
                self.assertIn("cancel-in-progress: true", source)

    def test_no_push_starts_a_check(self):
        # A commit is checked once, on its PR.
        for path in ROOT.glob("*.yml"):
            with self.subTest(workflow=path.stem):
                self.assertNotRegex(path.read_text(), r"(?m)^  push:")

    def test_pr_checkout(self):
        for workflow in ("ci", "code"):
            source = (ROOT / (workflow + ".yml")).read_text()
            with self.subTest(workflow=workflow):
                # Default checkout uses the event SHA. Only pruning uses the workflow revision.
                self.assertNotIn("ref:", source.split("  go-cache-prune:\n")[0])
