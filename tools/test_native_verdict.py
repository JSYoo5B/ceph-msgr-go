import copy
import errno
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import native_env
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
    """The printed plan of count single-row jobs (no sharing declarations)."""
    return plan.dispatch(plan.matrix(rows(count)))


def record(job, attempt=1, **changes):
    result = {"scenario": job["scenario"], "scenarios": plan.job_rows(job), "commit": SHA,
              "controller_sha": CONTROLLER, "run_id": RUN, "run_attempt": attempt, "result": "success",
              "test_result": "passed", "native_cleanup": "verified", "accepted": True,
              "image": job.get("image", native_env.IMAGE)}
    if "ceph" in job:
        result.update(planned_ceph=job["ceph"], observed_ceph=job["ceph"], ceph_check="matched")
    result.update(changes)
    return ("scenario-%d-%d-%s/result.json" % (RUN, attempt, job["scenario"]), result)


def passing(document):
    return [record(job) for job in plan.dispatched_jobs(document)]


def full_matrix():
    return plan.matrix(plan.load_catalog(), plan.plan_sources())


def full_plan():
    return plan.dispatch(full_matrix())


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
        jobs = full_matrix()["include"]
        document = plan.dispatch(full_matrix())
        self.assertEqual(plan.batch_problems(document, jobs), [])
        self.assertEqual(plan.dispatched_jobs(document), jobs)
        self.assertNotIn("include", document, "each job is printed once, in its batch")
        self.assertGreater(len(jobs), plan.MATRIX_JOB_LIMIT,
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
        jobs = plan.dispatched_jobs(document)
        lost = copy.deepcopy(document)
        lost["batches"][1]["include"] = []
        self.assertIn("batch 1 is empty", plan.batch_problems(lost))
        self.assertTrue(any("not the 257 planned jobs" in problem for problem in plan.batch_problems(lost, jobs)))
        twice = copy.deepcopy(document)
        twice["batches"][1]["include"].append(twice["batches"][0]["include"][0])
        self.assertIn("row osd.r0000 is dispatched 2 times", plan.batch_problems(twice))
        merged = copy.deepcopy(document)
        merged["batches"] = [{"batch": 0, "include": jobs}]
        merged["batch_ids"] = [0]
        self.assertIn("batch 0 has 257 jobs, more than the matrix limit of 256", plan.batch_problems(merged))
        numbered = copy.deepcopy(document)
        numbered["batch_ids"] = [0]
        self.assertTrue(plan.batch_problems(numbered))
        self.assertEqual(plan.batch_problems({"fixed": []}), ["the plan has no batches"])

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
        self.assertTrue(summary.endswith("; images of accepted jobs: %s (257)" % native_env.IMAGE), summary)

    def test_a_result_on_another_image_than_planned_fails(self):
        other = native_env.IMAGE[:-64] + "0" * 64
        document = planned(2)
        first, second = plan.dispatched_jobs(document)
        first["image"] = other
        problems, summary = native_verdict.verdict(document, [record(first), record(second)], SHA, RUN, 1)
        self.assertEqual(problems, [])
        self.assertIn("%s (1)" % other, summary)
        self.assertIn("%s (1)" % native_env.IMAGE, summary)
        for job, image in ((first, native_env.IMAGE), (second, other), (second, None)):
            with self.subTest(job=job["scenario"], image=image):
                records = [record(item, **({"image": image} if item is job else {})) for item in (first, second)]
                problems, summary = native_verdict.verdict(document, records, SHA, RUN, 1)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("ran on %r" % image, problems[0])
                self.assertIn("1 of 2 planned", summary)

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

    def test_preparation_and_native_failure_are_distinct(self):
        document = planned(1)
        job, = plan.dispatched_jobs(document)
        for failed, message in ((["clients_build"], "failed preparation: ['clients_build']"),
                                ([], "test 'failed'")):
            source = record(job, result="failure", accepted=False, failed_preparation=failed,
                            test_result="skipped" if failed else "failed")
            self.assertIn(message, self.check(document, [source])[0])

    def test_the_latest_attempt_of_a_job_decides(self):
        document = planned(2)
        first, second = plan.dispatched_jobs(document)
        rerun = [record(first), record(second, result="failure", accepted=False), record(second, attempt=2)]
        self.assertEqual(self.check(document, rerun, attempt=2), [])
        regressed = [record(first), record(second), record(second, attempt=2, result="failure", accepted=False)]
        self.assertTrue(self.check(document, regressed, attempt=2))

    def test_an_unbatched_plan_fails(self):
        document = planned(257)
        document["batches"] = [{"batch": 0, "include": plan.dispatched_jobs(document)}]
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
    return re.findall(r"^        uses: actions/upload-artifact@[^\n]+\n        with:\n          name: ((?:scenario|ceph-diagnostics|native-success|native-qualification|first-failure)-\$\{\{ github\.run_id \}\}.*)$", text, re.M)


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
        self.assertEqual(len(templates), 5)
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
                                  ("ci-command-request.yml", "run", "needs.request.outputs.matrix")):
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
        command = (WORKFLOWS / "ci-command-request.yml").read_text(encoding="utf-8")
        verdict = job_slice(command, "verdict")
        self.assertIn("needs: [request, run]", verdict)
        self.assertIn("always()", verdict)
        self.assertNotIn("write", verdict)
        report = job_slice(command, "report")
        self.assertIn("needs: [request, run, verdict, checks]", report)
        self.assertIn("NATIVE: ${{ needs.run.result == 'success' && needs.verdict.result || needs.run.result }}", report)



# A GitHub Actions expression evaluator for the operators the controllers'
# conditions use, with the documented loose equality: operands of different
# types are converted to numbers (null 0, booleans 1/0, strings parsed or
# NaN, arrays and objects NaN), and strings compare case-insensitively.
TOKEN = re.compile(r"\s*(?:(\|\||&&|==|!=|[()!.\[\],])|'((?:[^']|'')*)'|(\d+)|([A-Za-z_][A-Za-z0-9_-]*))")


def number(value):
    if value is None:
        return 0.0
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip()) if value.strip() else 0.0
        except ValueError:
            return float("nan")
    return float("nan")


def loose_equal(left, right):
    if isinstance(left, str) and isinstance(right, str):
        return left.lower() == right.lower()
    if type(left) is type(right) and not isinstance(left, (dict, list)):
        return left == right
    if isinstance(left, (dict, list)) and isinstance(right, (dict, list)):
        return left is right
    return number(left) == number(right)


def truthy(value):
    if isinstance(value, float) and value != value:
        return False
    return value not in (None, False, 0, "") or isinstance(value, (dict, list))


def evaluate(expression, context):
    tokens = []
    position = 0
    while position < len(expression.rstrip()):
        match = TOKEN.match(expression, position)
        assert match, "cannot read %r" % expression[position:]
        tokens.append(match.groups())
        position = match.end()
    stream = iter(tokens + [(None, None, None, None)])
    current = [next(stream)]

    def peek():
        return current[0]

    def take():
        token = current[0]
        current[0] = next(stream)
        return token

    def expect(symbol):
        token = take()
        assert token[0] == symbol, (symbol, token)

    def disjunction():
        value = conjunction()
        while peek()[0] == "||":
            take()
            right = conjunction()
            value = value if truthy(value) else right
        return value

    def conjunction():
        value = comparison()
        while peek()[0] == "&&":
            take()
            right = comparison()
            value = right if truthy(value) else value
        return value

    def comparison():
        value = unary()
        if peek()[0] in ("==", "!="):
            operator = take()[0]
            equal = loose_equal(value, unary())
            return equal if operator == "==" else not equal
        return value

    def unary():
        if peek()[0] == "!":
            take()
            return not truthy(unary())
        return postfix()

    def postfix():
        value = primary()
        while peek()[0] in (".", "["):
            if take()[0] == ".":
                key = take()[3]
                value = value.get(key) if isinstance(value, dict) else None
            else:
                index = disjunction()
                expect("]")
                if isinstance(value, list) and isinstance(index, (int, float)) and 0 <= index < len(value):
                    value = value[int(index)]
                elif isinstance(value, dict) and isinstance(index, str):
                    value = value.get(index)
                else:
                    value = None
        return value

    def primary():
        symbol, string, digits, name = take()
        if symbol == "(":
            value = disjunction()
            expect(")")
            return value
        if string is not None:
            return string.replace("''", "'")
        if digits is not None:
            return int(digits)
        if name in ("true", "false"):
            return name == "true"
        if name == "null":
            return None
        if peek()[0] == "(":
            take()
            arguments = []
            while peek()[0] != ")":
                arguments.append(disjunction())
                if peek()[0] == ",":
                    take()
            expect(")")
            if name == "always":
                return True
            if name == "contains":
                return arguments[1].lower() in arguments[0].lower()
            if name == "startsWith":
                return arguments[0].lower().startswith(arguments[1].lower())
            if name == "format":
                return arguments[0].format(*arguments[1:])
            if name == "fromJSON":
                return json.loads(arguments[0])
            raise AssertionError("function %s" % name)
        return context.get(name)

    value = disjunction()
    assert peek()[0] is None and peek()[3] is None, "trailing input in %r" % expression
    return value


def job_condition(text, job):
    return re.search(r"^    if: (.*)$", job_slice(text, job), re.M).group(1)


def step_expression(text, job, name):
    return re.search(r"^\s+%s: \$\{\{ (.*) \}\}$" % name, job_slice(text, job), re.M).group(1)


def selections():
    """(name, printed plan) for no native job, one batch and several."""
    return [("checks only", plan.dispatch({"include": [], "fixed": ["unit"]})),
            ("one batch", plan.dispatch(plan.matrix(rows(1)))),
            ("one full batch", plan.dispatch(plan.matrix(rows(256)))),
            ("three batches", plan.dispatch(plan.matrix(rows(513))))]


def controller_outputs(document):
    return dict(plan.controller_outputs(document), matrix=json.dumps(document, separators=(",", ":")))


class ExpressionTests(unittest.TestCase):
    def test_evaluator_follows_documented_coercion(self):
        self.assertTrue(evaluate("0 == null", {}))
        self.assertFalse(evaluate("0 != null", {}))
        self.assertTrue(evaluate("'true' == 'TRUE'", {}))
        self.assertFalse(evaluate("'false' == 'true'", {}))
        self.assertTrue(evaluate("'unit' != null", {}))
        self.assertTrue(evaluate("always() && 'a' == 'a'", {}))

    def test_the_old_batch_predicate_skips_batch_zero(self):
        # The control: the condition this replaced is false for every plan
        # with native jobs, because its first batch number is 0.
        old = "needs.request.outputs.accepted == 'true' && fromJSON(needs.request.outputs.matrix).batch_ids[0] != null"
        for name, document in selections()[1:]:
            context = {"needs": {"request": {"outputs": dict(controller_outputs(document), accepted="true")}}}
            self.assertFalse(evaluate(old, context), name)

    def test_request_conditions_follow_the_plan(self):
        text = (WORKFLOWS / "ci-command-request.yml").read_text(encoding="utf-8")
        for name, document in selections():
            with self.subTest(name):
                native = bool(document["batches"])
                outputs = dict(controller_outputs(document), accepted="true")
                context = {"needs": {"request": {"outputs": outputs}}}
                self.assertEqual(truthy(evaluate(job_condition(text, "run"), context)), native)
                self.assertEqual(truthy(evaluate(job_condition(text, "verdict"), context)), native)
                self.assertEqual(truthy(evaluate(job_condition(text, "checks"), context)), bool(document["fixed"]))
                self.assertEqual(evaluate(step_expression(text, "report", "HAS_NATIVE"), context), native)
                self.assertEqual(evaluate(step_expression(text, "report", "HAS_CHECKS"), context), bool(document["fixed"]))
                matrix = evaluate("fromJSON(needs.request.outputs.checks)", context)
                self.assertEqual(matrix, {"fixed": document["fixed"]})
                outputs["accepted"] = "false"
                for job in ("run", "verdict", "checks"):
                    self.assertFalse(truthy(evaluate(job_condition(text, job), context)), job)

    def test_periodic_source_and_deferral(self):
        text = (WORKFLOWS / "periodic.yml").read_text()
        platform = (WORKFLOWS / "platform-checks.yml").read_text()
        receipts = re.findall(r"^      - name: (?:Extract observed native parent results for scheduled history|"
                              r"Keep compact platform history input)\n        if: (.*)$", platform, re.M)
        self.assertEqual(len(receipts), 4)
        for branch in ("main", "develop", "topic"):
            for ref in ("main", "develop", "topic"):
                for event in ("schedule", "workflow_dispatch", "pull_request"):
                    github = dict(event_name=event, ref=f"refs/heads/{ref}", workflow_sha=SHA,
                                  event={"repository": {"default_branch": branch}})
                    plan_job = dict(result="success", outputs={})
                    ctx = dict(github=github, needs={"plan": plan_job}, inputs={"ref": SHA})
                    allowed = branch == ref and branch != "topic" and event != "pull_request"
                    scheduled = allowed and event == "schedule"
                    for job in ("prepare", "plan"):
                        self.assertEqual(evaluate(job_condition(text, job), ctx), allowed)
                    self.assertEqual(evaluate(job_condition(text, "history"), ctx), scheduled)
                    for condition in receipts:
                        self.assertEqual(evaluate(condition, ctx), scheduled)
                    ctx["inputs"]["ref"] = CONTROLLER
                    for condition in receipts:
                        self.assertFalse(evaluate(condition, ctx))
                    plan_job["outputs"]["deferred"] = "true"
                    for job in ("ceph", "checks", "summary", "history"):
                        self.assertFalse(evaluate(job_condition(text, job), ctx))

    def test_periodic_conditions_follow_the_plan(self):
        text = (WORKFLOWS / "periodic.yml").read_text(encoding="utf-8")
        for name, document in selections():
            with self.subTest(name):
                context = {"needs": {"plan": {"outputs": controller_outputs(document)}}}
                self.assertEqual(truthy(evaluate(job_condition(text, "ceph"), context)), bool(document["batches"]))
                if document["batches"]:
                    batches = evaluate(re.search(r"batch: \$\{\{ (.*) \}\}", job_slice(text, "ceph")).group(1), context)
                    self.assertEqual(batches, list(range(len(document["batches"]))))

    def test_conditions_never_compare_an_element_with_null(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            text = path.read_text(encoding="utf-8")
            self.assertEqual(re.findall(r"\]\s*[!=]=\s*null", text), [], path.name)
            self.assertNotIn("outputs.matrix).include", text, path.name)
            self.assertNotIn("outputs.matrix).fixed", text, path.name)

    def test_outputs_command_prints_the_controller_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            for name, document in selections():
                path = Path(directory) / "plan.json"
                path.write_text(json.dumps(document))
                with redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(plan.main(["outputs", str(path)]), 0)
                lines = dict(line.split("=", 1) for line in out.getvalue().splitlines())
                self.assertEqual(lines["native"], "true" if document["batches"] else "false", name)
                self.assertEqual(json.loads(lines["checks"]), {"fixed": document["fixed"]})
            broken = copy.deepcopy(selections()[-1][1])
            broken["batch_ids"] = [0]
            path.write_text(json.dumps(broken))
            with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()):
                self.assertEqual(plan.main(["outputs", str(path)]), 2)
            self.assertEqual(out.getvalue(), "")


# The largest current selections, as the controllers carry them.
LARGE_SELECTIONS = (["all"], ["group:osd"])
# Linux's limit on one environment string (MAX_ARG_STRLEN, 32 pages of 4 KiB).
ENVIRONMENT_STRING_LIMIT = 32 * 4096


def printed(selectors):
    arguments = [word for selector in selectors for word in ("--select", selector)]
    with redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()):
        assert plan.main(["plan", *arguments]) == 0
    return out.getvalue()


def environment_values(text):
    """Every ${{ }} value of an env: mapping in a workflow."""
    values, inside, indent = [], False, 0
    for line in text.splitlines():
        stripped = line.strip()
        current = len(line) - len(line.lstrip())
        if stripped == "env:":
            inside, indent = True, current
            continue
        if inside and stripped and current <= indent:
            inside = False
        if inside and stripped and not stripped.startswith("#"):
            values += re.findall(r"\$\{\{ (.*?) \}\}", stripped)
    return values


class TransportTests(unittest.TestCase):
    def test_no_plan_reaches_a_step_environment(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            for value in environment_values(path.read_text(encoding="utf-8")):
                with self.subTest(workflow=path.name, value=value):
                    self.assertNotRegex(value, r"outputs\.matrix\b")
                    self.assertTrue("inputs.matrix" not in value or value == "fromJSON(inputs.matrix).batch", value)

    def workflow_matrix(self, text):
        line = subprocess.check_output([sys.executable, ROOT / ".github/scripts/native_matrix.py"],
                                       input=text, text=True)
        self.assertTrue(line.startswith("matrix="))
        self.assertLessEqual(len(line.encode("utf-16-le")), plan.PLAN_OUTPUT_LIMIT)
        return json.loads(line.removeprefix("matrix="))

    def test_display_names_restart_each_batch_without_changing_jobs(self):
        self.assertEqual(self.workflow_matrix("{}"), {})
        document = {"batches": plan.batches([{"scenario": "osd.a.t-write"}, {"scenario": "osd.b.t-write"},
                                              {"scenario": "osd.c.t-read"}], limit=2)}
        matrix = self.workflow_matrix(json.dumps(document))
        self.assertEqual([batch.pop("title") for batch in matrix["batches"]], ["Tests", "Tests 2"])
        self.assertEqual([batch.pop("names") for batch in matrix["batches"]], [["OSD write (a)", "OSD write (b)"], ["OSD read"]])
        self.assertEqual(matrix, document)
        for path in ("actions/native-plan/action.yml", "workflows/periodic.yml", "workflows/ci-command-request.yml"):
            self.assertIn("python3 .github/scripts/native_matrix.py", (WORKFLOWS.parent / path).read_text())

    def test_large_selections_fit_their_transports(self):
        for selectors in LARGE_SELECTIONS:
            with self.subTest(selectors=selectors):
                text = printed(selectors)
                document = json.loads(text)
                self.workflow_matrix(text)
                # The planning job's output and every per-batch workflow input.
                self.assertLessEqual(len(text.encode("utf-16-le")), plan.PLAN_OUTPUT_LIMIT)
                for chunk in document["batches"]:
                    self.assertLessEqual(len(chunk["include"]), plan.MATRIX_JOB_LIMIT)
                # Only these small values reach an environment.
                for name, value in plan.controller_outputs(document):
                    self.assertLess(len(("%s=%s" % (name, value)).encode()), 4096, name)
                self.assertGreater(len(text.encode()), 64 * 1024, "a large selection for this control")

    def test_a_plan_sized_environment_string_cannot_start_a_process(self):
        # The transport this replaced: on Linux, one environment string of the
        # full plan's size cannot start the step's shell, while the outputs
        # that replaced it can.
        text = printed(["all"])
        self.assertGreater(len(text.encode()), ENVIRONMENT_STRING_LIMIT)
        small = dict(plan.controller_outputs(json.loads(text)))
        if not sys.platform.startswith("linux"):
            return
        with self.assertRaises(OSError) as raised:
            subprocess.run(["/bin/sh", "-c", "true"], env={"MATRIX": text}, check=True)
        self.assertEqual(raised.exception.errno, errno.E2BIG)
        subprocess.run(["/bin/sh", "-c", "true"], env={"NATIVE": small["native"], "CHECKS": small["checks"]}, check=True)

    def test_job_output_boundary_counts_utf16_bytes(self):
        for text in ("abc\n", "a\U0001f600\n", json.dumps("é") + "\n"):
            limit = len(text.encode("utf-16-le"))
            with self.subTest(text=text), mock.patch.object(plan, "PLAN_OUTPUT_LIMIT", limit):
                plan.check_output_size(text)
                with self.assertRaises(plan.PlanError):
                    plan.check_output_size(text + "a")

    def test_the_planner_refuses_a_plan_beyond_a_job_output(self):
        with mock.patch.object(plan, "PLAN_OUTPUT_LIMIT", 1000), redirect_stdout(io.StringIO()) as out, \
                redirect_stderr(io.StringIO()) as err:
            self.assertEqual(plan.main(["plan", "--select", "all"]), 2)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("more than a job output's 1000", err.getvalue())


if __name__ == "__main__":
    unittest.main()
