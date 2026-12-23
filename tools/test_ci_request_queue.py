"""The pull request's CI request queue (ci-command.yml, ci-command-request.yml).

Read from the workflow text: the serve job holds the per-PR group with
queue: max for the whole request pipeline, ordinary comments never take a
place in it, and a request that ends without its own final status is
announced by a job outside the group.
"""
from pathlib import Path
import re
import unittest

import ci_command
import workflow_lint
from test_native_verdict import evaluate, job_condition, job_slice, truthy

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
FILTER = ("(github.event_name == 'workflow_dispatch' && github.ref == format('refs/heads/{0}', "
          "github.event.repository.default_branch)) || (github.event_name == 'issue_comment' && "
          "(startsWith(github.event.comment.body, '/ci') || contains(github.event.comment.body, '/ci ')))")
RESULTS = ("success", "failure", "cancelled", "skipped")


def step(text, job, name):
    """One step's text, from its name to the next step of the job."""
    body = job_slice(text, job)
    start = body.index("      - name: %s\n" % name)
    end = body.find("\n      - ", start + 1)
    return body[start:] if end < 0 else body[start:end + 1]


def env_block(text):
    """The step's env mapping as {name: expression}."""
    block = text.split("        env:\n", 1)[1]
    values = {}
    for line in block.splitlines():
        match = re.fullmatch(r"          ([A-Z_]+): (.+)", line)
        if match is None:
            break
        values[match[1]] = match[2]
    return values


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.outer = (WORKFLOWS / "ci-command.yml").read_text(encoding="utf-8")
        self.pipeline = (WORKFLOWS / "ci-command-request.yml").read_text(encoding="utf-8")

    def test_serve_holds_the_bounded_queue_for_the_whole_pipeline(self):
        workflow_lint.command_queue_source(self.outer)
        serve = job_slice(self.outer, "serve")
        self.assertIn("    uses: ./.github/workflows/ci-command-request.yml\n", serve)
        self.assertEqual(self.outer.count("uses: ./.github/workflows/ci-command-request.yml"), 1)
        self.assertNotIn("runs-on", serve)
        self.assertIn("    concurrency:\n      group: %s\n      cancel-in-progress: false\n      queue: max\n"
                      % workflow_lint.GROUP, serve)
        self.assertIn("    permissions:\n      actions: read\n      contents: read\n      pull-requests: write\n      statuses: write\n", serve)
        for job in ("run", "checks"):
            self.assertIn("    permissions:\n      contents: read\n", job_slice(self.pipeline, job))
            self.assertNotIn("actions: read", job_slice(self.pipeline, job))
        for publisher in ("request", "report"):
            self.assertIn("actions: read", job_slice(self.pipeline, publisher))
        self.assertIn("      selectors: ${{ inputs.selectors || '' }}\n", serve)
        self.assertIn("      pull_request: ${{ inputs.pull_request || '' }}\n", serve)
        # The /ci filter decides before the queue: other comments skip serve
        # and never take one of its places.
        self.assertEqual(job_condition(self.outer, "serve"), FILTER)
        self.assertEqual(self.outer.count("concurrency:"), 1)

    def test_the_pipeline_is_only_called_and_serializes_only_publication(self):
        self.assertIn("on:\n  workflow_call:\n", self.pipeline)
        self.assertNotIn("issue_comment:", self.pipeline.split("\npermissions:", 1)[0])
        self.assertEqual(self.pipeline.count("concurrency:"), 2)
        for job in ("request", "report"):
            self.assertIn("group: required-requested-ci", job_slice(self.pipeline, job))
        self.assertNotRegex(job_slice(self.pipeline, "request"), r"(?m)^    if:")
        self.assertIn("        value: ${{ jobs.report.outputs.reported }}\n", self.pipeline)
        # Revision pinning and request-specific status stay in the pipeline.
        self.assertIn("Capture the tested revision once", self.pipeline)
        self.assertIn("ref: ${{ needs.request.outputs.sha }}", self.pipeline)
        self.assertEqual(self.pipeline.count('context="ci-command/run-$GITHUB_RUN_ID/attempt-$GITHUB_RUN_ATTEMPT"'), 2)

    def test_reported_follows_the_final_status(self):
        report = job_slice(self.pipeline, "report")
        self.assertIn("    outputs:\n      reported: ${{ steps.publish.outputs.reported }}\n", report)
        publish = step(self.pipeline, "report", "Publish the final status and a summary comment")
        self.assertIn("        id: publish\n", publish)
        status = publish.index('gh api "repos/$GITHUB_REPOSITORY/statuses/$SHA"')
        reported = publish.index('echo "reported=true" >> "$GITHUB_OUTPUT"')
        self.assertLess(status, reported)
        self.assertEqual(publish.count("reported=true"), 1)

    def test_notice_is_outside_the_queue_and_runs_only_without_a_result(self):
        notice = job_slice(self.outer, "notice")
        self.assertIn("    needs: serve\n", notice)
        self.assertNotIn("concurrency", notice)
        self.assertIn("    permissions:\n      contents: read\n      pull-requests: write\n    steps:", notice)
        condition = job_condition(self.outer, "notice")
        for result in RESULTS:
            for reported in ("true", "", None):
                with self.subTest(result=result, reported=reported):
                    outputs = {} if reported is None else {"reported": reported}
                    context = {"needs": {"serve": {"result": result, "outputs": outputs}}}
                    expected = result in ("failure", "cancelled") and reported != "true"
                    self.assertEqual(truthy(evaluate(condition, context)), expected)

    def test_notice_uses_the_trusted_parser_with_the_same_inputs(self):
        notice = job_slice(self.outer, "notice")
        self.assertIn("          ref: ${{ github.workflow_sha }}\n          persist-credentials: false\n", notice)
        again = step(self.outer, "notice", "Parse the command again")
        original = step(self.pipeline, "request", "Parse and authorize the command")
        self.assertEqual(env_block(again), env_block(original))
        self.assertIn("run: python3 tools/ci_command.py request\n", again)
        publish = step(self.outer, "notice", "Publish the notice")
        env = env_block(publish)
        self.assertEqual(env["SERVE_RESULT"], "${{ needs.serve.result }}")
        self.assertEqual(env["COMMAND"], "${{ steps.parse.outputs.command }}")
        self.assertIn('python3 tools/ci_command.py notice > "$RUNNER_TEMP/notice.md"', publish)
        self.assertIn('if ! test -s "$RUNNER_TEMP/notice.md"; then exit 0; fi', publish)
        self.assertIn('if test -n "$NUMBER"; then', publish)
        self.assertTrue(publish.rstrip().endswith("exit 1"))

    def test_readme_documents_the_queue_contract(self):
        readme = (ROOT / ".github/scenarios/README.md").read_text(encoding="utf-8")
        section = " ".join(readme.split("### Request queue\n", 1)[1].split("\n## ", 1)[0].split())
        for phrase in ("up to %d" % ci_command.QUEUE_PENDING_LIMIT, "queue: max", "first in, first out",
                       "head when the comment is posted", "captured", "notice", "pull_request",
                       "ci-command/run-<run>/attempt-<attempt>"):
            self.assertIn(phrase, section)


if __name__ == "__main__":
    unittest.main()
