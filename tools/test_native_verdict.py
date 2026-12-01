import copy
import io
import json
from pathlib import Path
import re
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import native_verdict
import scenario_plan as plan

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
SHA = "a" * 40
CONTROLLER = "b" * 40
RUN = 4242


def rows(count):
    return [{"id": "osd.r%04d" % number, "group": "osd",
             "params": {"key": "aes", "service": "aes", "family": "4", "test_run": "^TestR%04d$" % number}}
            for number in range(count)]


def planned(count):
    """A plan of count single-row jobs (no sharing declarations)."""
    return plan.matrix(rows(count))


def record(job, attempt=1, **changes):
    result = {"scenario": job["scenario"], "scenarios": plan.job_rows(job), "commit": SHA,
              "controller_sha": CONTROLLER, "run_id": RUN, "run_attempt": attempt, "result": "success",
              "test_result": "passed", "native_cleanup": "verified", "accepted": True}
    result.update(changes)
    return ("scenario-%d-%d-%s/result.json" % (RUN, attempt, job["scenario"]), result)


def passing(document):
    return [record(job) for job in document["include"]]


def full_plan():
    return plan.matrix(plan.load_catalog(), plan.plan_sources())


class BatchTests(unittest.TestCase):
    def test_boundaries(self):
        for count, sizes in ((0, []), (1, [1]), (255, [255]), (256, [256]), (257, [256, 1]),
                             (512, [256, 256]), (513, [256, 256, 1])):
            with self.subTest(count=count):
                document = planned(count)
                self.assertEqual([len(chunk["include"]) for chunk in document["batches"]], sizes)
                self.assertEqual(document["batch_ids"], list(range(len(sizes))))
                self.assertEqual(plan.batch_problems(document), [])

    def test_full_plan_dispatches_every_row_and_sequence_row_once(self):
        catalog = plan.load_catalog()
        document = full_plan()
        self.assertEqual(plan.batch_problems(document), [])
        self.assertGreater(len(document["include"]), plan.MATRIX_JOB_LIMIT,
                           "the current full plan needs more than one batch")
        self.assertTrue(all(len(chunk["include"]) <= plan.MATRIX_JOB_LIMIT for chunk in document["batches"]))
        dispatched = [row for chunk in document["batches"] for job in chunk["include"] for row in plan.job_rows(job)]
        self.assertEqual(sorted(dispatched), sorted(entry["id"] for entry in catalog))
        self.assertEqual(len(dispatched), len(set(dispatched)))
        sequences = [job for chunk in document["batches"] for job in chunk["include"] if "test_sequence" in job]
        self.assertTrue(sequences, "the full plan has fixture sequences")
        for job in sequences:
            self.assertEqual(len(plan.job_rows(job)), int(job["sequence_rows"]))

    def test_batch_problems_refuse_a_lost_duplicated_or_oversized_dispatch(self):
        document = planned(257)
        lost = copy.deepcopy(document)
        lost["batches"][1]["include"] = []
        self.assertIn("batch 1 is empty", plan.batch_problems(lost))
        self.assertTrue(any("not the 257 planned jobs" in problem for problem in plan.batch_problems(lost)))
        twice = copy.deepcopy(document)
        twice["batches"][1]["include"].append(twice["batches"][0]["include"][0])
        self.assertIn("row osd.r0000 is dispatched 2 times", plan.batch_problems(twice))
        merged = copy.deepcopy(document)
        merged["batches"] = [{"batch": 0, "include": merged["include"]}]
        merged["batch_ids"] = [0]
        self.assertIn("batch 0 has 257 jobs, more than the matrix limit of 256", plan.batch_problems(merged))
        numbered = copy.deepcopy(document)
        numbered["batch_ids"] = [0]
        self.assertTrue(plan.batch_problems(numbered))
        self.assertEqual(plan.batch_problems({"include": []}), ["the plan has no batches"])

    def test_the_planner_refuses_to_print_an_unbatched_plan(self):
        oversized = lambda include, limit=plan.MATRIX_JOB_LIMIT: [{"batch": 0, "include": include}]
        with mock.patch.object(plan, "batches", oversized), redirect_stdout(io.StringIO()) as out, \
                redirect_stderr(io.StringIO()) as err:
            self.assertEqual(plan.main(["plan", "--select", "all"]), 2)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("more than the matrix limit of 256", err.getvalue())


class VerdictTests(unittest.TestCase):
    def check(self, document, records, attempt=1, sha=SHA):
        return native_verdict.verdict(document, records, sha, RUN, attempt)[0]

    def test_every_accepted_job_passes(self):
        document = planned(257)
        problems, summary = native_verdict.verdict(document, passing(document), SHA, RUN, 1)
        self.assertEqual(problems, [])
        self.assertIn("257 of 257 planned native jobs (257 rows, 2 batches) accepted", summary)

    def test_sequence_jobs_are_identified_by_their_rows(self):
        document = full_plan()
        self.assertEqual(self.check(document, passing(document)), [])

    def test_missing_failed_skipped_cancelled_and_foreign_results_fail(self):
        document = planned(257)
        last = document["batches"][1]["include"][0]
        cases = {
            "missing": (passing(document)[:-1], "has no result"),
            "failed": (passing(document)[:-1] + [record(last, result="failure", accepted=False)], "was not accepted"),
            "cancelled": (passing(document)[:-1] + [record(last, result="cancelled", accepted=False)], "was not accepted"),
            "skipped": (passing(document)[:-1] + [record(last, result="skipped", test_result="skipped", accepted=False)],
                        "was not accepted"),
            "unaccepted": (passing(document)[:-1] + [record(last, accepted=False)], "was not accepted"),
            "wrong commit": (passing(document)[:-1] + [record(last, commit="c" * 40)], "tested"),
            "other run": (passing(document)[:-1] + [record(last, run_id=RUN + 1)], "belongs to run"),
            "later attempt": (passing(document)[:-1] + [record(last, attempt=2)], "outside 1..1"),
            "duplicate": (passing(document) + [record(last)], "has 2 results in attempt 1"),
            "unplanned": (passing(document) + [record({"scenario": "osd.extra"})], "unplanned job osd.extra"),
            "no rows": (passing(document) + [("x/result.json", {"run_id": RUN})], "names no rows"),
        }
        for name, (records, message) in cases.items():
            with self.subTest(name):
                problems = self.check(document, records)
                self.assertTrue(problems)
                self.assertTrue(any(message in problem for problem in problems), problems)

    def test_the_latest_attempt_of_a_job_decides(self):
        document = planned(2)
        first, second = document["include"]
        rerun = [record(first), record(second, result="failure", accepted=False), record(second, attempt=2)]
        self.assertEqual(self.check(document, rerun, attempt=2), [])
        regressed = [record(first), record(second), record(second, attempt=2, result="failure", accepted=False)]
        self.assertTrue(self.check(document, regressed, attempt=2))

    def test_an_unbatched_plan_fails(self):
        document = planned(257)
        document["batches"] = [{"batch": 0, "include": document["include"]}]
        document["batch_ids"] = [0]
        self.assertTrue(any("matrix limit" in problem for problem in self.check(document, passing(document))))

    def test_command_line_reads_artifact_directories(self):
        document = planned(3)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps(document))
            for source, result in passing(document):
                path = root / "results" / source
                path.parent.mkdir(parents=True)
                path.write_text(json.dumps(result))
            arguments = ["--plan", str(root / "plan.json"), "--results", str(root / "results"), "--sha", SHA,
                         "--run-id", str(RUN), "--attempt", "1"]
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(native_verdict.main(arguments), 0)
            self.assertIn("3 of 3 planned native jobs", out.getvalue())
            (root / "results" / passing(document)[0][0]).write_text("{")
            with redirect_stdout(io.StringIO()) as out:
                self.assertEqual(native_verdict.main(arguments), 1)
            self.assertIn("is unreadable", out.getvalue())
            self.assertIn("has no result", out.getvalue())


def artifact_templates(text):
    return re.findall(r"^\s+name: ((?:scenario|ceph-diagnostics|native-success)-\$\{\{ github\.run_id \}\}.*)$", text, re.M)


def render(template, batch, index, scenario):
    values = {"github.run_id": str(RUN), "github.run_attempt": "1", "fromJSON(inputs.matrix).batch": str(batch),
              "strategy.job-index": str(index), "matrix.scenario": scenario}
    name = re.sub(r"\$\{\{ ([^}]+) \}\}", lambda match: values[match.group(1)], template)
    assert "${{" not in name, name
    return name


def job_slice(text, job):
    """One job's text in a workflow's jobs mapping."""
    start = text.index("\n  %s:\n" % job, text.index("\njobs:\n"))
    end = re.search(r"\n  [a-z-]+:\n", text[start + 1:])
    return text[start:start + 1 + end.start()] if end else text[start:]


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.native = (WORKFLOWS / "native-scenarios.yml").read_text(encoding="utf-8")

    def test_artifact_names_are_distinct_across_batches(self):
        templates = artifact_templates(self.native)
        self.assertEqual(len(templates), 3)
        document = full_plan()
        for template in templates:
            names = [render(template, chunk["batch"], index, job["scenario"])
                     for chunk in document["batches"] for index, job in enumerate(chunk["include"])]
            self.assertEqual(len(names), len(set(names)), template)
            # Failures at local index 0 of two batches.
            self.assertNotEqual(render(template, 0, 0, "osd.same"), render(template, 1, 0, "osd.same"))

    def test_a_name_without_the_batch_collides(self):
        # The control: the failed-diagnostics name before batching.
        template = [name for name in artifact_templates(self.native) if name.startswith("ceph-diagnostics")][0]
        unbatched = template.replace("${{ fromJSON(inputs.matrix).batch }}-", "")
        self.assertNotEqual(unbatched, template)
        self.assertEqual(render(unbatched, 0, 0, "osd.a"), render(unbatched, 1, 0, "osd.b"))

    def test_the_job_is_bound_to_its_batch(self):
        self.assertIn("BATCH: ${{ fromJSON(inputs.matrix).batch }}", self.native)
        self.assertLess(self.native.index("Bind the job to its planned batch"), self.native.index("actions/checkout"))

    def test_only_the_first_job_of_the_first_batch_writes_the_image_cache(self):
        step = self.native[self.native.index("      - name: Prepare a bounded shared fixture image archive"):]
        condition = re.search(r"^\s+if: (.*)$", step, re.M).group(1)
        self.assertIn("github.event_name == 'schedule'", condition)
        self.assertIn("fromJSON(inputs.matrix).batch == 0 && strategy.job-index == 0", condition)
        document = full_plan()
        owners = [(chunk["batch"], index) for chunk in document["batches"]
                  for index, _ in enumerate(chunk["include"]) if chunk["batch"] == 0 and index == 0]
        self.assertEqual(owners, [(0, 0)])
        self.assertEqual(len(re.findall(r"strategy\.job-index == 0", self.native)), 1)

    def test_controllers_call_the_native_workflow_once_per_batch(self):
        for name, job, source in (("periodic.yml", "ceph", "needs.plan.outputs.matrix"),
                                  ("ci-command.yml", "run", "needs.request.outputs.matrix")):
            with self.subTest(name):
                text = (WORKFLOWS / name).read_text(encoding="utf-8")
                self.assertEqual(text.count("uses: ./.github/workflows/native-scenarios.yml"), 1)
                caller = job_slice(text, job)
                self.assertIn("uses: ./.github/workflows/native-scenarios.yml", caller)
                self.assertIn("fail-fast: false", caller)
                self.assertIn("max-parallel: 1", caller)
                self.assertIn("batch: ${{ fromJSON(%s).batch_ids }}" % source, caller)
                self.assertIn("matrix: ${{ toJSON(fromJSON(%s).batches[matrix.batch]) }}" % source, caller)
                self.assertNotIn(").include", caller)
                self.assertIn("name: native-plan-${{ github.run_id }}", text)
                self.assertIn("pattern: scenario-${{ github.run_id }}-*", text)
                self.assertIn("python3 tools/native_verdict.py", text)

    def test_the_aggregate_verdict_decides_the_result(self):
        periodic = (WORKFLOWS / "periodic.yml").read_text(encoding="utf-8")
        summary = job_slice(periodic, "summary")
        self.assertIn("if: always()", summary)
        final = summary[summary.index("Require every batch and the platform checks to have passed"):]
        for line in ('test "$RESULT" = success', 'test "$CHECKS" = success', 'test "$VERDICT" = success'):
            self.assertIn(line, final)
        command = (WORKFLOWS / "ci-command.yml").read_text(encoding="utf-8")
        verdict = job_slice(command, "verdict")
        self.assertIn("needs: [request, run]", verdict)
        self.assertIn("always()", verdict)
        self.assertNotIn("write", verdict)
        report = job_slice(command, "report")
        self.assertIn("needs: [request, run, verdict, checks]", report)
        self.assertIn("NATIVE: ${{ needs.run.result == 'success' && needs.verdict.result || needs.run.result }}", report)


if __name__ == "__main__":
    unittest.main()
