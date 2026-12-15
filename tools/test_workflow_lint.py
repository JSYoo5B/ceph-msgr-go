import itertools
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import workflow_lint as lint


class QueueWorkflowTest(unittest.TestCase):
    def setUp(self):
        self.mapping = [
            "      group: " + lint.GROUP,
            "      cancel-in-progress: false",
            "      queue: max",
        ]
        self.prefix = "name: example\non: push\njobs:\n  before:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n  serve:\n"
        self.suffix = "    uses: ./.github/workflows/called.yml\n  after:\n    needs: serve\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n"

    def source(self, entries=None):
        return self.prefix + "    concurrency:\n" + "\n".join(entries or self.mapping) + "\n" + self.suffix

    def test_preserves_all_other_text_and_line_numbers(self):
        for entries in itertools.permutations(self.mapping):
            source = self.source(list(entries))
            adapted = lint.command_queue_source(source)
            self.assertEqual(adapted, source.replace("      queue: max\n", "\n"))
            self.assertEqual(adapted.count("\n"), source.count("\n"))

    def test_comments_and_blank_lines(self):
        source = self.source([self.mapping[0], "      # queue rationale", "", *self.mapping[1:]])
        self.assertIn("      # queue rationale", lint.command_queue_source(source))
        for entry in ["      queue: max # inline", "      queue: 'max'", "      queue: &capacity max",
                      "      queue: *capacity", "      <<: *queue", "        queue: max", "\tqueue: max",
                      "     queue: max"]:
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                lint.command_queue_source(self.source([*self.mapping[:2], entry]))

    def test_invalid_value_cancel_and_group(self):
        for value in ["single", "100", "true", "MAX", "${{ 'max' }}", "max\n        extra: value"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                lint.command_queue_source(self.source().replace("queue: max", "queue: " + value))
        # queue: max with cancel-in-progress: true is a GitHub validation error.
        for value in ["true", "${{ false }}", '"false"', "*cancel"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                lint.command_queue_source(self.source().replace("cancel-in-progress: false", "cancel-in-progress: " + value))
        with self.assertRaises(ValueError):
            lint.command_queue_source(self.source().replace(lint.GROUP, "basic"))
        for header in ("    concurrency: &shared", "    concurrency: {group: x, queue: max}"):
            with self.subTest(header=header), self.assertRaises(ValueError):
                lint.command_queue_source(self.source().replace("    concurrency:", header))

    def test_duplicate_missing_unknown_keys(self):
        for entry in self.mapping + ["      unexpected: value"]:
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                lint.command_queue_source(self.source(self.mapping + [entry]))
        for index in range(3):
            with self.assertRaises(ValueError):
                lint.command_queue_source(self.source(self.mapping[:index] + self.mapping[index + 1:]))
        with self.assertRaises(ValueError):
            lint.command_queue_source(self.source().replace(self.suffix, "    concurrency:\n      group: extra\n" + self.suffix))

    def test_queue_only_in_the_serve_job(self):
        source = self.source()
        # A workflow-level mapping, a second queue, a missing or repeated
        # serve job, and a queue outside concurrency are all refused.
        cases = {
            "workflow level": source.replace("jobs:\n", "concurrency:\n  group: x\n  cancel-in-progress: false\n  queue: max\njobs:\n"),
            "workflow level, no queue": source.replace("jobs:\n", "concurrency:\n  group: x\njobs:\n"),
            "other job": source + "    concurrency:\n      group: other\n      queue: max\n",
            "step input": source + "    with:\n      queue: max\n",
            "quoted key": source + "    with:\n      'queue': max\n",
            "no serve job": source.replace("  serve:\n", "  served:\n"),
            "two serve jobs": source + "  serve:\n    runs-on: ubuntu-latest\n",
            "nested serve key": source.replace("  serve:\n", "  wrapper:\n    serve:\n"),
        }
        for name, text in cases.items():
            with self.subTest(name), self.assertRaises(ValueError):
                lint.command_queue_source(text)

    def test_other_workflows_and_other_queue_keys_are_not_adapted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workflows = root / ".github/workflows"
            workflows.mkdir(parents=True)
            source = self.source() + "unknown-root-key: bad\n"
            other = "jobs:\n  serve:\n    concurrency:\n      queue: max\n"
            (workflows / "ci-command.yml").write_text(source)
            (workflows / "baseline.yml").write_text(other)
            with patch.object(lint.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)) as run:
                self.assertEqual(lint.lint(root), 1)
            self.assertEqual(run.call_count, 2)
            inputs = [call.kwargs["input"] for call in run.call_args_list]
            self.assertIn(other, inputs)
            self.assertIn(source.replace("      queue: max\n", "\n"), inputs)
            self.assertTrue(all("-stdin-filename" in call.args[0] for call in run.call_args_list))

    def test_native_queues_bound_the_shared_runner_budget(self):
        workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
        expected = {
            "native-scenarios.yml": {None: "ceph-native-call-${{ inputs.baseline && 'baseline' || fromJSON(inputs.matrix).include[6] && (fromJSON(inputs.matrix).slots[0] < 3 && 'large-a' || 'large-b') || fromJSON('[1,2,3,4,5,6]')[fromJSON(inputs.matrix).slots[0]] || 1 }}",
                                     "ceph": "ceph-native-${{ inputs.baseline && 'baseline' || fromJSON('[1,2,3,4,5,6]')[fromJSON(inputs.matrix).slots[strategy.job-index]] || 1 }}"},
            "msgr-capture-poc.yml": {"live": "ceph-native-standalone"},
            "rgw-native.yml": {"native": "ceph-native-standalone"},
            "platform-checks.yml": {"race": "ceph-native-standalone",
                                    "windows-ceph": "ceph-native-standalone"},
        }
        for name, owners in expected.items():
            with self.subTest(workflow=name):
                self.assertEqual(lint.QUEUES[name], owners)
                source = (workflows / name).read_text()
                adapted = lint.queue_source(name, source)
                self.assertEqual(adapted, "".join(
                    "\n" if line.strip() == "queue: max" else line
                    for line in source.splitlines(keepends=True)))
                for before, after in [("queue: max", "queue: single"),
                                      ("cancel-in-progress: false", "cancel-in-progress: true"),
                                      ("group: ceph-native-", "group: other-")]:
                    with self.assertRaises(ValueError):
                        lint.queue_source(name, source.replace(before, after, 1))
                with self.assertRaises(ValueError):
                    lint.queue_source(name, source + "queue: max\n")
        # One baseline, six shared slots and one standalone job.
        batch = (workflows / "native-scenarios.yml").read_text()
        self.assertRegex(batch, r"(?m)^    strategy:\n      fail-fast: false\n      max-parallel: 6$")

        for before, after in (("include[6]", "include[7]"), ("slots[0] < 3", "slots[0] < 4"),
                              ("slots[strategy.job-index]", "slots[0]")):
            with self.assertRaises(ValueError):
                lint.queue_source("native-scenarios.yml", batch.replace(before, after))

    def test_repo_keeps_baseline_cancellation_and_request_status(self):
        root = Path(__file__).resolve().parents[1]
        source = (root / ".github/workflows/ci-command.yml").read_text()
        lint.command_queue_source(source)
        pipeline = (root / ".github/workflows/ci-command-request.yml").read_text()
        # Only publishers share the status queue. Holding it across the native
        # run would block all other pull requests from updating their status.
        for name, owners in (("ci-command-request.yml", ("request", "report")),
                             ("requested-ci-gate.yml", ("evaluate",))):
            text = (root / ".github/workflows" / name).read_text()
            self.assertEqual(lint.QUEUES[name], dict.fromkeys(owners, "required-requested-ci"))
            self.assertEqual(text.count("concurrency:"), len(owners))
            lint.queue_source(name, text)
            with self.assertRaises(ValueError):
                lint.queue_source(name, text.replace("group: required-requested-ci", "group: other", 1))
        self.assertIn('context="ci-command/run-$GITHUB_RUN_ID/attempt-$GITHUB_RUN_ATTEMPT"', pipeline)
        self.assertEqual(pipeline.count("actions/runs/${{ github.run_id }}/attempts/${{ github.run_attempt }}"), 2)
        self.assertIn("needs.request.outputs.sha", pipeline)
        self.assertIn("cancel-in-progress: true", (root / ".github/workflows/ci.yml").read_text())

if __name__ == "__main__":
    unittest.main()
