"""Runner architectures: chosen per request, honored by the workflow, checked
in the result.

A request chooses another runner architecture than the default amd64 with
one `arch:<architecture>` selector (ci_command.py admits the form,
scenario_plan.py ARCHITECTURES lists the architectures). These checks keep
an architecture request to named rows within its job limit, one fixture per
ordinary job, keep broad requests and rows from choosing an architecture,
keep native-scenarios.yml's runner labels equal to the planner's table and
the result's architecture observations wired, and keep a result whose
runner or image architecture is not the planned one from being accepted,
by the job's recorder and by the aggregate verdict.
"""
import contextlib
import io
import json
from pathlib import Path
import re
import tempfile
import unittest

import ci_command
import native_env
import native_terminal
import native_verdict
import scenario_plan as plan

WORKFLOW = plan.ROOT / ".github" / "workflows" / "native-scenarios.yml"
README = plan.ROOT / ".github" / "scenarios" / "README.md"
# The frozen Linux arm64 set of #306 (A1 to A3).
ARM64_ROWS = [
    "mon-mgr.aes256k.ip4",
    "osd.aes256k.ip4.osd-store-bluestore",
    "mds-cephfs.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-suite-1c00e7",
]
# The ordinary job budget an architecture job keeps (native-scenarios.yml).
ORDINARY_MINUTES = 45
# The budget #306 froze for the Linux arm64 set: 3 jobs, 135 job-minutes.
ARM64_BUDGET_MINUTES = 135


def job_text():
    text = WORKFLOW.read_text(encoding="utf-8")
    return text[text.index("\n  ceph:\n"):]


def step(text, name):
    start = text.index("      - name: %s\n" % name)
    end = text.find("\n      - ", start + 1)
    return text[start:] if end < 0 else text[start:end]


def run_plan(*selectors):
    """(exit status, printed plan or None, stderr) of plan with selectors."""
    out, err = io.StringIO(), io.StringIO()
    args = ["plan"] + [part for selector in selectors for part in ("--select", selector)]
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        status = plan.main(args)
    return status, json.loads(out.getvalue()) if status == 0 else None, err.getvalue()


class ArchitectureSelectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scenarios = plan.load_catalog()
        cls.by_id = {entry["id"]: entry for entry in cls.scenarios}

    def test_the_command_admits_the_architecture_form_only(self):
        self.assertEqual(ci_command.parse_comment("/ci run arch:arm64 %s" % ARM64_ROWS[0]), ["arch:arm64", ARM64_ROWS[0]])
        for selector in ("arch:", "arch:ARM64", "arch:arm-64", "arch:arm64:x", "Arch:arm64"):
            with self.subTest(selector=selector):
                with self.assertRaises(ci_command.CommandError):
                    ci_command.parse_comment("/ci run %s %s" % (selector, ARM64_ROWS[0]))

    def test_the_frozen_arm64_set_plans_one_job_per_row_on_arm64(self):
        for sid in ARM64_ROWS:
            self.assertIn(sid, self.by_id)
        status, document, err = run_plan("arch:arm64", *ARM64_ROWS)
        self.assertEqual(status, 0, err)
        jobs = plan.dispatched_jobs(document)
        self.assertEqual(sorted(job["scenario"] for job in jobs), sorted(ARM64_ROWS))
        for job in jobs:
            self.assertEqual(job, dict(self.by_id[job["scenario"]]["params"], scenario=job["scenario"], arch="arm64"))
        self.assertEqual(document["fixed"], [])
        self.assertIn("on arm64 (ubuntu-24.04-arm): 3 jobs of at most 3", err)

    def test_a_default_request_carries_no_architecture(self):
        status, document, err = run_plan(*ARM64_ROWS)
        self.assertEqual(status, 0, err)
        self.assertFalse([job for job in plan.dispatched_jobs(document) if plan.ARCH in job])
        full = plan.matrix(self.scenarios, plan.plan_sources())["include"]
        self.assertFalse([job for job in full if plan.ARCH in job])

    def test_an_architecture_request_groups_no_fixture_sequence(self):
        sequence = next(job for job in plan.jobs(self.scenarios, plan.plan_sources()) if len(job) > 1)
        ids = [entry["id"] for entry in sequence[:2]]
        status, document, err = run_plan(*ids)
        self.assertEqual(status, 0, err)
        self.assertEqual(len(plan.dispatched_jobs(document)), 1)
        status, document, err = run_plan("arch:arm64", *ids)
        self.assertEqual(status, 0, err)
        jobs = plan.dispatched_jobs(document)
        self.assertEqual([job["scenario"] for job in jobs], ids)
        for job in jobs:
            for key in plan.SEQUENCE_PARAMS + (plan.JOB_MINUTES,):
                self.assertNotIn(key, job)

    def test_an_architecture_request_names_rows_within_its_limit(self):
        long_row = next(entry["id"] for entry in self.scenarios if plan.long_row_minutes(entry["params"]))
        fourth = next(entry["id"] for entry in self.scenarios if entry["id"] not in ARM64_ROWS
                      and not plan.long_row_minutes(entry["params"]))
        refused = {
            ("arch:arm64", "all"): "takes row identifiers only, not 'all'",
            ("arch:arm64", "group:osd"): "takes row identifiers only, not 'group:osd'",
            ("arch:arm64", "group:checks"): "takes row identifiers only",
            ("arch:arm64", "unit"): "takes row identifiers only, not 'unit'",
            ("arch:arm64", long_row): "does not run long row",
            ("arch:arm64", *ARM64_ROWS, fourth): "plans at most 3 jobs, not 4",
            ("arch:arm64",): "names no row",
            ("arch:riscv64", ARM64_ROWS[0]): "unknown architecture 'riscv64'",
            ("arch:amd64", ARM64_ROWS[0]): "amd64 is the default and needs no selector",
            ("arch:arm64", "arch:amd64", ARM64_ROWS[0]): "one architecture",
            ("arch:arm64", "no-such-row"): "takes row identifiers only",
        }
        for selectors, reason in refused.items():
            with self.subTest(selectors=selectors):
                status, document, err = run_plan(*selectors)
                self.assertEqual(status, 2, err)
                self.assertIsNone(document)
                self.assertIn(reason, err)

    def test_a_row_cannot_choose_its_architecture(self):
        row = dict(self.scenarios[0], params=dict(self.scenarios[0]["params"], arch="arm64"))
        problems = plan.validate_catalog([row])
        self.assertTrue(any("parameter arch" in problem for problem in problems), problems)
        self.assertIn(plan.ARCH, native_env.PLANNER_KEYS)
        job = dict(self.scenarios[0]["params"], scenario=self.scenarios[0]["id"], arch="arm64")
        self.assertNotIn("CEPH_MSGR_TEST_ARCH", native_env.environment(job))

    def test_the_budget_of_an_architecture_request(self):
        # An architecture job is neither a sequence nor a long row, so it
        # keeps the ordinary budget, and the job limit bounds the request.
        timeout = re.findall(r"(?m)^    timeout-minutes: (.+)$", job_text())
        self.assertEqual(len(timeout), 1)
        self.assertTrue(timeout[0].endswith("|| %d) }}" % ORDINARY_MINUTES), timeout[0])
        self.assertEqual(plan.ARCHITECTURES["arm64"][1] * ORDINARY_MINUTES, ARM64_BUDGET_MINUTES)
        for name, (_, limit) in plan.ARCHITECTURES.items():
            with self.subTest(architecture=name):
                self.assertLessEqual(limit * ORDINARY_MINUTES, ARM64_BUDGET_MINUTES)


class ArchitectureWorkflowTests(unittest.TestCase):
    def test_the_runner_labels_are_exactly_the_planners(self):
        runs_on = re.findall(r"(?m)^    runs-on: (.+)$", job_text())
        self.assertEqual(len(runs_on), 1)
        honored = re.findall(r"matrix\.arch == '([a-z0-9]+)' && '([A-Za-z0-9.-]+)'", runs_on[0])
        self.assertEqual(dict(honored), {name: label for name, (label, _) in plan.ARCHITECTURES.items()})
        self.assertTrue(runs_on[0].endswith("|| 'ubuntu-latest' }}"), runs_on[0])
        self.assertEqual(plan.ARCHITECTURES["arm64"][0], "ubuntu-24.04-arm")

    def test_the_recorder_receives_the_planned_and_pulled_architectures(self):
        text = job_text()
        pull = step(text, "Pre-pull the pinned Ceph fixture image")
        self.assertIn("id: image_pull", pull)
        self.assertIn("echo \"architecture=$(docker image inspect --format '{{.Architecture}}' \"$IMAGE\"", pull)
        recorder = step(text, "Record the scenario result")
        self.assertIn("PLANNED_ARCH: ${{ matrix.arch || '%s' }}" % plan.DEFAULT_ARCHITECTURE, recorder)
        self.assertIn("PULLED_IMAGE_ARCH: ${{ steps.image_pull.outputs.architecture }}", recorder)
        # The fixture's manifest reaches the diagnostics directory the
        # recorder reads.
        run = step(text, "Real MON, MGR and opt-in OSD protocol verification")
        self.assertIn("CEPH_MSGR_TEST_DIAGNOSTICS: ${{ runner.temp }}/ceph-diagnostics", run)
        self.assertEqual(native_terminal.FIXTURE_MANIFEST.parts[0], "ceph-diagnostics")
        self.assertEqual(native_terminal.DEFAULT_ARCHITECTURE, plan.DEFAULT_ARCHITECTURE)
        self.assertEqual(set(native_terminal.RUNNER_ARCHITECTURES.values()),
                         {plan.DEFAULT_ARCHITECTURE} | set(plan.ARCHITECTURES))

    def test_the_readme_documents_the_request(self):
        text = README.read_text(encoding="utf-8")
        self.assertIn("/ci run arch:arm64 " + " ".join(ARM64_ROWS), text)


class ArchitectureResultTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = dict(TESTED_SHA="a" * 40, CONTROLLER_SHA="b" * 40, RUN_ID="23", RUN_ATTEMPT="1",
                        SCENARIO="row", RESULT="success", TEST_OUTCOME="success", IMAGE="image")
        (self.root / "expected-tests.json").write_text(json.dumps({
            "selector": "^TestNative$", "expected": [["api", "TestNative"]]}))
        (self.root / "ceph-tests.log").write_text("Running Ceph test suite: api\n--- PASS: TestNative (1s)\n")

    def manifest(self, architecture):
        path = self.root / native_terminal.FIXTURE_MANIFEST
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps({"image": "image", "architecture": architecture}))

    def record(self, **changes):
        result = native_terminal.record(self.env | changes, self.root)
        for path in (self.root / "scenario-result").iterdir():
            path.unlink()
        (self.root / "scenario-result").rmdir()
        return result

    def test_an_arm64_job_is_accepted_only_when_every_observation_is_arm64(self):
        arm = dict(PLANNED_ARCH="arm64", RUNNER_ARCH="ARM64", PULLED_IMAGE_ARCH="arm64")
        self.manifest("arm64")
        result = self.record(**arm)
        self.assertTrue(result["accepted"])
        self.assertEqual((result["planned_arch"], result["runner_arch"], result["pulled_image_arch"],
                          result["fixture_image_arch"], result["architecture_check"]),
                         ("arm64", "arm64", "arm64", "arm64", "matched"))
        cases = {
            # The negative control of #306: the fixture reports amd64.
            "fixture amd64": (dict(arm), "amd64", "mismatched"),
            "runner x64": (dict(arm, RUNNER_ARCH="X64"), "arm64", "mismatched"),
            "pulled amd64": (dict(arm, PULLED_IMAGE_ARCH="amd64"), "arm64", "mismatched"),
            "no manifest": (dict(arm), None, "unobserved"),
            "no pull record": (dict(arm, PULLED_IMAGE_ARCH=""), "arm64", "unobserved"),
            "unknown runner": (dict(arm, RUNNER_ARCH="ARM"), "arm64", "unobserved"),
        }
        for name, (env, fixture, check) in cases.items():
            with self.subTest(name):
                manifest = self.root / native_terminal.FIXTURE_MANIFEST
                if fixture is None:
                    manifest.unlink(missing_ok=True)
                else:
                    self.manifest(fixture)
                result = self.record(**env)
                self.assertEqual(result["architecture_check"], check)
                self.assertFalse(result["accepted"])
                self.assertEqual(result["result"], "failure")

    def test_a_default_job_fails_only_on_a_mismatch(self):
        result = self.record(RUNNER_ARCH="X64", PULLED_IMAGE_ARCH="amd64")
        self.assertEqual((result["planned_arch"], result["architecture_check"]), ("amd64", "unobserved"))
        self.assertTrue(result["accepted"])
        self.manifest("amd64")
        result = self.record(RUNNER_ARCH="X64", PULLED_IMAGE_ARCH="amd64")
        self.assertEqual(result["architecture_check"], "matched")
        self.assertTrue(result["accepted"])
        self.manifest("arm64")
        result = self.record(RUNNER_ARCH="X64", PULLED_IMAGE_ARCH="amd64")
        self.assertEqual(result["architecture_check"], "mismatched")
        self.assertFalse(result["accepted"])

    def test_a_malformed_manifest_is_unobserved(self):
        for content in ("{", "[]", json.dumps({"architecture": "ARM64"}), json.dumps({"architecture": 64})):
            with self.subTest(content=content):
                path = self.root / native_terminal.FIXTURE_MANIFEST
                path.parent.mkdir(exist_ok=True)
                path.write_text(content)
                self.assertEqual(native_terminal.fixture_architecture(self.root), "unobserved")

    def test_the_verdict_requires_the_planned_architecture(self):
        rows = [{"id": "osd.a", "group": "osd", "params": {"key": "aes", "service": "aes", "family": "4"}},
                {"id": "osd.b", "group": "osd", "params": {"key": "aes", "service": "aes", "family": "4"}}]
        document = plan.dispatch(plan.on_architecture(plan.matrix(rows), "arm64"))
        sha = "a" * 40

        def result(job, **changes):
            record = {"scenario": job["scenario"], "scenarios": plan.job_rows(job), "commit": sha, "run_id": 7,
                      "run_attempt": 1, "result": "success", "accepted": True, "planned_arch": "arm64",
                      "runner_arch": "arm64", "architecture_check": "matched"}
            record.update(changes)
            return ("scenario-%s/result.json" % job["scenario"], record)

        jobs = plan.dispatched_jobs(document)
        problems, _ = native_verdict.verdict(document, [result(job) for job in jobs], sha, 7, 1)
        self.assertEqual(problems, [])
        for changes in ({"runner_arch": "amd64"}, {"planned_arch": "amd64"}, {"architecture_check": "unobserved"},
                        {"planned_arch": None, "runner_arch": None, "architecture_check": None}):
            with self.subTest(changes=changes):
                records = [result(jobs[0], **changes), result(jobs[1])]
                problems, _ = native_verdict.verdict(document, records, sha, 7, 1)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn("job osd.a planned on arm64", problems[0])


if __name__ == "__main__":
    unittest.main()
