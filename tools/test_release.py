"""Offline qualification rehearsal and rejection cases."""
from contextlib import redirect_stdout
import copy
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import named_artifacts
import release
import scenario_declarations


SHA = "a" * 40
CONTROLLER = "c" * 40


def result(scenario, number=1, arch="amd64"):
    return dict(scenario=scenario, scenarios=[scenario], run_id=7, run_attempt=number,
                planned_arch=arch, runner_arch=arch, architecture_check="matched",
                commit=SHA, accepted=True, result="success")


def write(root, batch, record):
    name = "scenario-7-%d-%d-0-%s" % (record["run_attempt"], batch, record["scenario"])
    directory = root / name
    directory.mkdir()
    (directory / "result.json").write_text(json.dumps(record))
    return directory


class Planning(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = release.planner.load_catalog_document()

    def test_real_git_checkout_and_changed_candidate(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            def git(*args):
                return subprocess.check_output(["git", *args], cwd=temp, text=True).strip()
            git("init", "-q")
            git("config", "user.name", "Test")
            git("config", "user.email", "test@example.invalid")
            # The trusted reader discovers these actual declarations from Git
            # objects even though the selected tree has no release controller.
            for path, text in scenario_declarations.tree_sources(release.planner.ROOT).items():
                if any(row in text for row in release.ARM64):
                    target = root / path
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_text(text, encoding="utf-8")
                    git("add", path)
            git("commit", "-qm", "candidate")
            sha = git("rev-parse", "HEAD")
            args = [sys.executable, release.__file__, "plan", "--mode", "rehearse",
                    "--sha", sha, "--output", "plan.json"]
            done = subprocess.run(args, cwd=temp, capture_output=True, text=True,
                                  env=dict(os.environ, GITHUB_RUN_ATTEMPT="3"))
            self.assertEqual(done.returncode, 0, done.stderr)
            plan = json.loads((root / "plan.json").read_text())
            self.assertEqual(plan["sha"], sha)
            self.assertEqual(plan["plan_attempt"], 3)
            self.assertEqual([(job.get("arch", "amd64"), job["scenario"])
                              for job in release.planner.dispatched_jobs(plan)],
                             [("amd64", "mon-mgr.aes256k.ip4"), ("arm64", "mon-mgr.aes256k.ip4")])
            self.assertEqual(plan["fixed"], [])
            self.assertNotIn("coverage", plan)
            git("commit", "-qm", "changed", "--allow-empty")
            for bad in (sha, sha[:12], "HEAD"):
                args[5] = bad
                self.assertNotEqual(subprocess.run(args, cwd=temp, capture_output=True).returncode, 0)

    def test_every_release_row_and_suite(self):
        plan = release.build(SHA, self.catalog, "qualify")
        self.assertEqual(set(plan["fixed"]), set(release.CHECKS))
        self.assertEqual(len(release.planner.dispatched_jobs(plan)), len(self.catalog["scenarios"]) + 3)
        for case in ("long", "arm", "duplicate", "windows", "unit"):
            altered = copy.deepcopy(plan)
            if case == "long":
                for batch in altered["batches"]:
                    batch["include"] = [job for job in batch["include"] if "job_minutes" not in job]
            elif case == "arm":
                altered["batches"].pop()
            elif case == "duplicate":
                altered["batches"].append(altered["batches"][0])
            else:
                altered["fixed"].remove("windows-ceph" if case == "windows" else case)
            with self.subTest(case=case), self.assertRaises(ValueError):
                release.validate_scope(altered, self.catalog)
        platform = release.planner.CHECKS_WORKFLOW.read_text()
        expected = release.expected_names(plan, 1, platform)
        self.assertEqual(len(expected), len(self.catalog["scenarios"]) + 3 + 12 + 2)
        legacy = platform + "\n  capacity:\n    uses: ./.github/workflows/native-capacity.yml\n"
        allocations = {"Platform / capacity / allocate"} | {
            f"Native ({batch['batch']}) / capacity / allocate" for batch in plan["batches"]}
        self.assertTrue(expected.isdisjoint(allocations))
        self.assertEqual(release.expected_names(plan, 1, legacy), expected | allocations)

    def test_each_dimension_requires_exact_membership(self):
        plan = release.build(SHA, self.catalog, "qualify")
        for dimension in ("amd64", "arm64", "fixed"):
            for change in ("missing", "duplicate", "unexpected"):
                altered = copy.deepcopy(plan)
                if dimension == "fixed":
                    entries = altered["fixed"]
                    extra = "other"
                else:
                    entries = next(batch["include"] for batch in altered["batches"]
                                   if batch["include"][0].get("arch", "amd64") == dimension)
                    extra = dict(entries[0], scenario="other")
                if change == "missing":
                    entries.pop()
                else:
                    entries.append(entries[0] if change == "duplicate" else extra)
                with self.subTest(dimension=dimension, change=change), self.assertRaises(ValueError):
                    release.validate_scope(altered, self.catalog)
        plan["batches"][0]["include"][0]["test_run"] = "^TestOther$"
        with self.assertRaisesRegex(ValueError, "inputs differ"):
            release.validate_scope(plan, self.catalog)

    def test_frozen_artifact_and_dispatch_boundary(self):
        def read_object(command, **kwargs):
            self.assertEqual(command[:2], ["git", "show"])
            sha, path = command[2].split(":")
            self.assertEqual(sha, SHA)
            source = release.planner.ROOT / path
            return source.read_text() if kwargs.get("text") else source.read_bytes()

        with tempfile.TemporaryDirectory() as temp, mock.patch.object(release, "revision"), \
                mock.patch.object(release.planner, "load_catalog_document", return_value=self.catalog), \
                mock.patch.object(subprocess, "check_output", side_effect=read_object):
            args = SimpleNamespace(sha=SHA, mode="qualify", selectors="", repetitions=1,
                                   output=Path(temp) / "plan.json")
            with redirect_stdout(io.StringIO()) as output:
                release.plan_command(args)
            frozen = json.loads(args.output.read_text())
            matrix, checks = output.getvalue().splitlines()
            self.assertNotIn("coverage", json.loads(matrix.removeprefix("matrix=")))
            self.assertEqual(json.loads(checks.removeprefix("checks="))["fixed"], frozen["fixed"])
            release.verify_coverage(frozen, release.coverage(frozen, release.planner.CHECKS_WORKFLOW.read_text()))
            size = len(output.getvalue().encode("utf-16-le"))
            with mock.patch.object(release.planner, "PLAN_OUTPUT_LIMIT", size), redirect_stdout(io.StringIO()):
                release.plan_command(args)
            args.output.unlink()
            with mock.patch.object(release.planner, "PLAN_OUTPUT_LIMIT", size - 1), redirect_stdout(io.StringIO()) as out:
                with self.assertRaises(release.planner.PlanError):
                    release.plan_command(args)
                self.assertFalse(args.output.exists())
                self.assertEqual(out.getvalue(), "")

    def test_qualification_fingerprint(self):
        platform = release.planner.CHECKS_WORKFLOW.read_text()
        plan = release.build(SHA, self.catalog, "qualify")
        plan["windows"] = [row for row, _ in release.windows_interop.PROFILES]
        plan["runtime_images"] = {role: release.native_env.IMAGE for role in release.IMAGE_SOURCES}
        required = release.coverage(plan, platform)
        self.assertEqual(required["version"], 1)
        self.assertEqual(set(required["platform"]), set(release.CHECKS))
        self.assertEqual({row["scenario"] for row in required["native"] if row["arch"] == "arm64"},
                         set(release.ARM64))
        self.assertEqual({row["image"] for row in required["native"]},
                         {row["params"].get("image", release.native_env.IMAGE) for row in self.catalog["scenarios"]})
        frozen = dict(coverage=required, coverage_sha256=release.fingerprint(required))
        equivalent = copy.deepcopy(plan)
        equivalent.update(sha=CONTROLLER, plan_attempt=7, execution=dict(run_id="33", controller=SHA))
        equivalent["batches"].reverse()
        equivalent["fixed"].reverse()
        for batch in equivalent["batches"]:
            batch["include"].reverse()
        same = release.coverage(equivalent, platform)
        self.assertEqual(release.canonical(required), release.canonical(same))
        release.verify_coverage(json.loads(json.dumps(frozen)), same)
        with self.assertRaisesRegex(ValueError, "digest"):
            release.verify_coverage(dict(frozen, coverage_sha256="0" * 64), required)

        for change in ("test_run", "image", "scenario", "arch", "windows", "platform", "check"):
            altered = copy.deepcopy(plan)
            job = altered["batches"][0]["include"][0]
            workflow = platform
            if change == "platform":
                workflow = platform.replace("macos-15", "macos-26")
            elif change == "check":
                workflow = platform.replace("Windows Ceph", "Windows relay")
            elif change == "windows":
                altered["runtime_images"]["windows"] = "example.invalid/other@sha256:" + "a" * 64
            elif change == "image":
                job["image"] = "example.invalid/other@sha256:" + "b" * 64
            else:
                job[change] = "other"
            with self.subTest(change=change):
                changed = release.coverage(altered, workflow)
                self.assertNotEqual(frozen["coverage_sha256"], release.fingerprint(changed))
                with self.assertRaisesRegex(ValueError, "coverage mismatch"):
                    release.verify_coverage(frozen, changed)
        plan["runtime_images"]["race"] = "example.invalid/other:latest"
        with self.assertRaisesRegex(ValueError, "pinned digest"):
            release.coverage(plan, platform)

    def test_candidate_windows_rows_match_the_qualification_set(self):
        source = (release.planner.ROOT / "tools/windows_interop.py").read_bytes()
        rows = release.windows_rows(source)
        self.assertEqual(len(rows), 3)
        with self.assertRaises(ValueError):
            release.windows_rows(source.replace(rows[0].encode(), b"another-row"))

    def test_candidate_windows_profiles_require_suites_and_parents(self):
        source = (release.planner.ROOT / "tools/windows_interop.py").read_text()
        for before, after in (
            ('("api", ("TestCephMDSSessionsIntegration",), 15),', ''),
            ('"TestCephTellIntegration",', ''),
            ('"TestCephOSDIOIntegration",', ''),
            ('"client", ("TestCephIntegration",)', '"api", ("TestCephIntegration",)'),
            ('"api", API_TESTS,', '"api", (),'),
        ):
            with self.subTest(before=before), self.assertRaises(ValueError):
                release.windows_rows(source.replace(before, after, 1))

    def test_replay_is_bounded_and_never_qualifies(self):
        row = release.ARM64[0]
        plan = release.build(SHA, self.catalog, "replay", [row], 2)
        self.assertEqual([batch["repetition_id"] for batch in plan["batches"]], [1, 2])
        self.assertFalse(plan["fixed"])
        for mode, names, count in (("qualify", [row], 1), ("qualify", [], 2),
                                   ("replay", [row], 0), ("replay", [row], 11),
                                   ("replay", ["all"], 1), ("replay", [], 1),
                                   ("replay", ["windows-ceph"], 1),
                                   ("replay", [entry["id"] for entry in self.catalog["scenarios"][:7]], 10)):
            with self.subTest(names=names, count=count), self.assertRaises((ValueError, release.planner.PlanError)):
                release.build(SHA, self.catalog, mode, names, count)

    def test_replay_reserves_one_client_build_per_staging_job_and_repetition(self):
        staged = [row["id"] for row in self.catalog["scenarios"]
                  if row["params"].get("osd_native_clients") == "1"]
        # Three 80-minute jobs fit ten times. A fourth would fit only if
        # the client build were free or charged just once per row.
        release.build(SHA, self.catalog, "replay", staged[:3], 10)
        with self.assertRaisesRegex(ValueError, "3000 job-minutes"):
            release.build(SHA, self.catalog, "replay", staged[:4], 10)

    def test_name_dependent_consumers_receive_the_collected_directories(self):
        workflows = release.planner.ROOT / ".github/workflows"
        for workflow, job, kind, destination, consumer in (
                ("release", "summary", "scenario", "results", "release.py verdict"),
                ("periodic", "history", "scenario", "history-results", "scenario_history.py publish"),
                ("periodic", "history", "platform-history", "history-results", "scenario_history.py publish")):
            with self.subTest(workflow=workflow, kind=kind):
                body = (workflows / (workflow + ".yml")).read_text().split(f"\n  {job}:\n")[1]
                self.assertIn("actions: read", body)
                download = "pattern: " + kind + "-${{ github.run_id }}-*\n          path: ${{ runner.temp }}/" + kind
                collect = f"python3 tools/named_artifacts.py {kind} {destination}"
                self.assertLess(body.index(download), body.index(collect))
                self.assertLess(body.index(collect), body.index(consumer))

    def test_replay_downloads_keep_the_artifact_identity(self):
        row = release.ARM64[0]
        for count in (1, 2):
            plan = release.build(SHA, self.catalog, "replay", [row], count)
            with self.subTest(count=count), tempfile.TemporaryDirectory() as temp:
                staging, results = Path(temp) / "scenario", Path(temp) / "results"
                staging.mkdir()
                if count == 1:
                    (staging / "result.json").write_text(json.dumps(result(row)))
                else:
                    for batch in range(count):
                        write(staging, batch, result(row))
                listing = f"qualification-plan-7\nscenario-7-1-0-0-{row}\n"
                with mock.patch("subprocess.check_output", return_value=listing) as lookup:
                    named_artifacts.collect(staging, results, "scenario", 7)
                    self.assertEqual(lookup.call_count, int(count == 1))
                release.evaluate(plan, results, SHA, "replay", 7, 1)

    def test_flat_download_needs_one_matching_artifact(self):
        with tempfile.TemporaryDirectory() as temp:
            staging = Path(temp) / "scenario"
            staging.mkdir()
            (staging / "result.json").write_text("{}")
            for listing in ("", "scenario-7-a\nscenario-7-b", "scenario-7-a/subdir"):
                with self.subTest(listing=listing), mock.patch("subprocess.check_output", return_value=listing), \
                        self.assertRaisesRegex(ValueError, "cannot identify"):
                    named_artifacts.collect(staging, Path(temp) / "results", "scenario", 7)

    def test_observations_never_substitute_for_each_other(self):
        row = release.ARM64[0]
        plan = release.build(SHA, self.catalog, "replay", [row], 2)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            write(root, 0, result(row))
            with self.assertRaisesRegex(ValueError, "no result"):
                release.evaluate(plan, root, SHA, "replay", 7, 1)
            write(root, 1, result(row) | {"accepted": False})
            with self.assertRaisesRegex(ValueError, "not accepted"):
                release.evaluate(plan, root, SHA, "replay", 7, 1)
            write(root, 1, result(row, 2))
            release.evaluate(plan, root, SHA, "replay", 7, 2)
            with self.assertRaises(ValueError):
                release.evaluate(plan, root, SHA, "qualify", 7, 2)
            fresh = release.build(SHA, self.catalog, "replay", [row], 2, plan_attempt=2)
            with self.assertRaisesRegex(ValueError, "no result"):
                release.evaluate(fresh, root, SHA, "replay", 7, 2)
            write(root, 0, result(row, 2))
            release.evaluate(fresh, root, SHA, "replay", 7, 2)

    def test_only_qualification_can_retry(self):
        workflow = (release.planner.ROOT / release.WORKFLOW).read_text()
        self.assertIn("release_retry: ${{ needs.plan.outputs.mode == 'qualify' }}", workflow)
        self.assertIn('test "$(git rev-parse HEAD)" = "$REVISION"', workflow)
        self.assertEqual(release.planner.CHECKS_WORKFLOW.read_text().count('test "$(git rev-parse HEAD)"'), 5)
        native = release.planner.NATIVE_WORKFLOW.read_text()
        self.assertIn('test "$RELEASE_RETRY" = true && test "$result" -eq 1', native)
        self.assertIn('exec python3 "$RUNNER_TEMP/release_retry.py"', native)


class Evidence(unittest.TestCase):
    def setUp(self):
        self.info = dict(id=7, run_attempt=2, path=release.WORKFLOW, event="workflow_dispatch", head_branch="main",
                         display_title="qualify " + SHA, status="completed", conclusion="success", head_sha=CONTROLLER)
        self.aggregate = "Qualification %s attempt 2" % SHA
        self.names = {"Plan " + SHA, "Native (0) / osd.a", "Platform / race", self.aggregate}
        self.jobs = {1: self.listing(1), 2: self.listing(2, failed_only=True)}
        self.calls = []

    def listing(self, attempt, *, failed_only=False):
        names = ["Plan " + SHA, "Native (0) / osd.a", "Platform / race",
                 "Qualification %s attempt %d" % (SHA, attempt)]
        jobs = []
        for index, name in enumerate(names):
            # The failed platform job and its aggregate run again. GitHub
            # reissues the other job IDs while retaining their timestamps.
            execution = 1 if failed_only and index < 2 else attempt
            minute = 10 * execution + index
            jobs.append(dict(id=100 * attempt + index, run_id=7, run_attempt=attempt,
                             name=name, status="completed", head_sha=CONTROLLER,
                             conclusion="failure" if attempt == 1 and index >= 2 else "success",
                             started_at=f"2026-01-01T00:{minute:02d}:00Z",
                             completed_at=f"2026-01-01T00:{minute:02d}:30Z"))
        return jobs

    def get(self, path):
        self.calls.append(path)
        if path == "actions/runs/7":
            return self.info
        if "per_page=100" in path:
            raise release.ServerError("HTTP 502")
        jobs = self.jobs[int(path.split("/")[4])]
        return {"total_count": len(jobs), "jobs": jobs}

    def test_failed_jobs_only_rerun_and_5xx_page_fallback(self):
        self.assertEqual(release.verify(self.get, 7, 2, SHA, self.names), CONTROLLER)
        self.assertEqual(self.calls, [
            "actions/runs/7",
            "actions/runs/7/attempts/2/jobs?per_page=100&page=1",
            "actions/runs/7/attempts/2/jobs?per_page=30&page=1",
            "actions/runs/7",
        ])

    def test_full_rerun_with_fresh_jobs(self):
        self.jobs[2] = self.listing(2)
        self.assertEqual(release.verify(self.get, 7, 2, SHA, self.names), CONTROLLER)

    def test_incomplete_latest_listing_cannot_borrow_earlier_successes(self):
        self.jobs[2] = self.jobs[2][2:]
        with self.assertRaisesRegex(ValueError, "missing jobs"):
            release.verify(self.get, 7, 2, SHA, self.names)

    def test_carried_success_must_belong_to_the_latest_attempt(self):
        self.jobs[2][0] = self.jobs[1][0]
        with self.assertRaisesRegex(ValueError, "ambiguous job"):
            release.verify(self.get, 7, 2, SHA, self.names)

    def test_run_must_still_be_successful_after_pagination(self):
        def changed(path):
            if path == "actions/runs/7" and path in self.calls:
                return dict(self.info, conclusion="cancelled")
            return self.get(path)
        with self.assertRaisesRegex(ValueError, "changed"):
            release.verify(changed, 7, 2, SHA, self.names)

    def test_missing_failed_skipped_cancelled_and_duplicates_fail(self):
        for state in ("failure", "cancelled", "skipped"):
            self.jobs[2][0]["conclusion"] = state
            with self.assertRaises(ValueError):
                release.verify(self.get, 7, 2, SHA, self.names)
        self.jobs[2][0]["conclusion"] = "success"
        self.jobs[2].append(self.jobs[2][0])
        with self.assertRaises(ValueError):
            release.verify(self.get, 7, 2, SHA, self.names)
        self.jobs[2].pop()
        self.jobs[2].pop(1)
        with self.assertRaises(ValueError):
            release.verify(self.get, 7, 2, SHA, self.names)

    def test_changed_candidate_workflow_branch_or_attempt_fails(self):
        for key, value in (("id", 8), ("head_branch", "topic"), ("path", "other.yml"), ("event", "push"),
                           ("display_title", "qualify " + CONTROLLER), ("display_title", "replay " + SHA),
                           ("run_attempt", 3), ("conclusion", "failure")):
            before = self.info[key]
            self.info[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                release.verify(self.get, 7, 2, SHA, self.names)
            self.info[key] = before

    def test_recovery_issue_is_typed_deduplicated_and_contains_no_log(self):
        issues = []
        def request(path, data=None):
            if data:
                self.assertEqual(data["type"], "Bug")
                self.assertIn("TestLost", data["body"])
                issues.append(dict(number=42, title=data["title"], type={"name": "Bug"}, labels=[{"name": "area:ci"}]))
                return issues[0]
            return issues
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            directory = write(root, 0, result("osd.a"))
            report = {"passed_on_retry": True, "failed": [["api", "TestLost"]]}
            path = directory / "release-retry.json"
            path.write_text(json.dumps(report))
            for attempt in (1, 2):
                release.report_recoveries(root, SHA, 7, attempt, request)
            self.assertEqual(len(issues), 1)
            path.write_text(json.dumps(report | {"failed": [["api", "TestLost\nextra content"]]}))
            with self.assertRaises(ValueError):
                release.report_recoveries(root, SHA, 7, 2, request)
