"""Offline qualification rehearsal and rejection cases."""
from contextlib import redirect_stderr, redirect_stdout
import copy
import io
import json
import re
import shutil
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
import scenario_history


SHA = "a" * 40
CONTROLLER = "c" * 40


def result(scenario, number=1, arch="amd64"):
    return dict(scenario=scenario, scenarios=[scenario], run_id=7, run_attempt=number,
                planned_arch=arch, runner_arch=arch, architecture_check="matched",
                commit=SHA, accepted=True, result="success", image=release.native_env.IMAGE)


def write(root, batch, record, index=0):
    name = "scenario-7-%d-%d-%d-%s" % (record["run_attempt"], batch, index, record["scenario"])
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
            mapping = dict(zip(release.REPRESENTATIVE_AREAS, release.ARM64))
            source = root / "tools/automatic_native.py"
            source.parent.mkdir(exist_ok=True)
            source.write_text(f"EXTENDED = {mapping!r}\nraise RuntimeError()")
            git("add", "tools/automatic_native.py")
            for path in ("tools/ceph_releases.json", "integration/fixture/ceph_releases.json"):
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text((release.planner.ROOT / path).read_text(encoding="utf-8"), encoding="utf-8")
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
            source.write_text("EXTENDED = {}")  # Ignore the working tree and the controller's own rows.
            args[4] = "representative"
            summary = root / "summary"
            done = subprocess.run(args, cwd=temp, capture_output=True, text=True,
                                  env=dict(os.environ, GITHUB_STEP_SUMMARY=str(summary)))
            self.assertEqual(done.returncode, 0, done.stderr)
            frozen = json.loads((root / "plan.json").read_text())
            self.assertEqual(frozen["representatives"], mapping)
            self.assertEqual(summary.read_text().strip(), release.representative_preview(frozen))
            self.assertEqual(json.loads(done.stdout.splitlines()[0].removeprefix("matrix=")), frozen)
            self.assertNotIn("coverage", frozen)
            git("commit", "-qm", "changed", "--allow-empty")
            for bad in (sha, sha[:12], "HEAD"):
                args[6] = bad
                self.assertNotEqual(subprocess.run(args, cwd=temp, capture_output=True).returncode, 0)

    def test_every_release_row_and_suite(self):
        plan = release.build(SHA, self.catalog, "qualify")
        self.assertEqual(set(plan["fixed"]), set(release.CHECKS))
        self.assertEqual(len(release.planner.dispatched_jobs(plan)), len(release.qualified_rows(self.catalog)) + 3)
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
        self.assertEqual(len(expected), len(release.qualified_rows(self.catalog)) + 3 + 10 + 2)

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

    def test_candidate_images_require_consistent_copies_and_keep_literal_history(self):
        pin = release.native_env.IMAGE
        current = (release.planner.ROOT / "tools/ceph_releases.json").read_text()
        for copies in ([], [current], [current, current], [current, current + " "]):
            files = dict(zip(("tools/ceph_releases.json", "integration/fixture/ceph_releases.json"), copies))
            files.update({path: f'{key} = "{pin}"' for path, key in release.IMAGE_SOURCES.values()})

            def read(command, **kwargs):
                path = command[2].split(":")[1]
                if path not in files:
                    raise subprocess.CalledProcessError(128, command)
                return files[path]

            with self.subTest(copies=len(copies)), mock.patch.object(subprocess, "check_output", side_effect=read):
                if copies and copies != [current, current]:
                    with self.assertRaisesRegex(ValueError, "fixture definition"):
                        release.candidate_images(SHA)
                else:
                    self.assertEqual(release.candidate_images(SHA), dict.fromkeys(release.IMAGE_SOURCES, pin))

    def test_frozen_artifact_and_dispatch_boundary(self):
        def read_object(command, **kwargs):
            self.assertEqual(command[:2], ["git", "show"])
            sha, path = command[2].split(":")
            self.assertEqual(sha, SHA)
            source = release.planner.ROOT / path
            return source.read_text() if kwargs.get("text") else source.read_bytes()

        with tempfile.TemporaryDirectory() as temp, mock.patch.object(release, "revision"), \
                mock.patch.object(release.planner, "load_catalog_document", return_value=self.catalog), \
                mock.patch.object(release.planner, "require_revision_pins"), \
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

    def test_every_mode_refuses_a_candidate_on_other_pins_before_dispatch(self):
        definition = (release.planner.ROOT / "tools/ceph_releases.json").read_text()

        def changed(family, **fields):
            document = json.loads(definition)
            document["releases"][family].update(fields)
            return json.dumps(document)

        commit = changed("tentacle", commit="b" * 40)
        image = changed("tentacle", image=release.native_env.IMAGE[:-64] + "0" * 64)
        umbrella = changed("umbrella", commit="b" * 40)
        row = release.REHEARSAL_ROW
        cases = [(mode, selectors, text, refused) for mode, selectors in
                 (("qualify", ""), ("replay", row), ("representative", ""), ("rehearse", ""))
                 for text, refused in ((definition, False), (commit, True), (image, True))]
        # A row needs only the pin of its own family.
        other = next(entry["id"] for entry in self.catalog["scenarios"] if entry["params"].get("ceph") == "umbrella")
        cases += [("replay", other, umbrella, True), ("replay", other, commit, False), ("replay", row, umbrella, False)]
        for number, (mode, selectors, text, refused) in enumerate(cases):
            def read(command, **kwargs):
                path = command[2].split(":")[1]
                source = text if path.endswith("ceph_releases.json") else (release.planner.ROOT / path).read_text()
                return source if kwargs.get("text") else source.encode()

            with self.subTest(case=number, mode=mode), tempfile.TemporaryDirectory() as temp, \
                    mock.patch.object(release, "revision"), \
                    mock.patch.object(release, "representatives", return_value={"control": row}), \
                    mock.patch.object(release.planner, "load_catalog_document", return_value=self.catalog), \
                    mock.patch.object(release.planner.scenario_catalog, "revision_text", return_value=text), \
                    mock.patch.object(subprocess, "check_output", side_effect=read), \
                    mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": "", "RELEASE_EXECUTION": ""}), \
                    redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()) as output:
                args = SimpleNamespace(sha=SHA, mode=mode, selectors=selectors, repetitions=1,
                                       output=Path(temp) / "plan.json")
                if refused:
                    with self.assertRaisesRegex(release.planner.PlanError, "of the tested revision pins"):
                        release.plan_command(args)
                    self.assertEqual(output.getvalue(), "")
                else:
                    release.plan_command(args)
                    self.assertIn("matrix=", output.getvalue())
                self.assertEqual(args.output.exists(), not refused)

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
                listing = "".join(f"scenario-7-1-{batch}-0-{row}\n" for batch in range(count)) + "qualification-plan-7\n"
                with mock.patch("subprocess.check_output", return_value=listing) as lookup:
                    named_artifacts.collect(staging, results, "scenario", 7)
                    self.assertEqual(lookup.call_count, 1)
                release.evaluate(plan, results, SHA, "replay", 7, 1)

    def test_a_truncated_download_names_its_cause(self):
        names = ["scenario-7-1-0-%d-a" % i for i in range(3)]
        with tempfile.TemporaryDirectory() as temp:
            staging = Path(temp) / "scenario"
            for present in ([], names[:2], names):
                shutil.rmtree(staging, ignore_errors=True)
                for name in present:
                    (staging / name).mkdir(parents=True)
                results = Path(temp) / ("results-%d" % len(present))
                with self.subTest(present=len(present)), \
                        mock.patch("subprocess.check_output", return_value="\n".join(names + ["other"])):
                    if present == names:
                        named_artifacts.collect(staging, results, "scenario", 7)
                        self.assertEqual(sorted(path.name for path in results.iterdir()), names)
                        continue
                    with self.assertRaisesRegex(ValueError, "incomplete artifact download: %d of 3 .* lists at most 1000"
                                                % (3 - len(present))):
                        named_artifacts.collect(staging, results, "scenario", 7)

    def test_a_full_matrix_uploads_one_result_per_job_and_fits_in_one_run(self):
        native = (release.planner.ROOT / ".github/workflows/native-scenarios.yml").read_text()
        steps = [step for step in native.split("\n      - ") if "uses: actions/upload-artifact@" in step]
        # Uploads that every passing qualification job makes. The others need a
        # failure, a retry or a row with reviewed success evidence.
        certain = [step for step in steps
                   if re.search(r"if: always\(\)(?: && inputs\.release_retry)?$", step, re.M)]
        self.assertEqual(len(certain), 1)
        self.assertIn("name: scenario-", certain[0])
        plan = release.build(SHA, self.catalog, "qualify")
        jobs = sum(len(batch["include"]) for batch in plan["batches"]) + len(plan["fixed"])
        release.require_artifact_room(plan, 0)
        room = release.ARTIFACT_LIMIT - release.ARTIFACT_RESERVE - jobs
        release.require_artifact_room(plan, room)
        # Repeating the whole run would add a second full set.
        for existing in (room + 1, jobs):
            with self.assertRaisesRegex(ValueError, "Repeat only the failed jobs, or push a new commit"):
                release.require_artifact_room(plan, existing)
        workflow = (release.planner.ROOT / ".github/workflows/release.yml").read_text()
        self.assertIn("ARTIFACTS: ${{ steps.route.outputs.artifacts }}", workflow)

    def test_flat_download_needs_one_matching_artifact(self):
        with tempfile.TemporaryDirectory() as temp:
            staging = Path(temp) / "scenario"
            staging.mkdir()
            (staging / "result.json").write_text("{}")
            for listing in ("", "scenario-7-a\nscenario-7-b", "scenario-7-a/subdir"):
                with self.subTest(listing=listing), mock.patch("subprocess.check_output", return_value=listing), \
                        self.assertRaisesRegex(ValueError, "cannot identify"):
                    named_artifacts.collect(staging, Path(temp) / "results", "scenario", 7)

    def test_release_replay_checks_family_even_with_matching_artifact_name(self):
        row = "mon-mgr.aes256k.ip4.ceph-umbrella.t-ceph"
        plan = release.build(SHA, self.catalog, "replay", [row])
        pin = release.native_env.RELEASES["umbrella"]
        job, = release.planner.dispatched_jobs(plan)
        self.assertEqual((job["ceph"], job["image"]), ("umbrella", pin["image"]))
        self.assertNotIn(row, [r["id"] for r in release.qualified_rows(self.catalog)])
        good = dict(result(row), planned_ceph="umbrella", observed_ceph="umbrella",
                    ceph_check="matched", image=pin["image"])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            folder = write(root, 0, good)
            release.evaluate(plan, root, SHA, "replay", 7, 1)
            for key, wrong in (("planned_ceph", "squid"), ("observed_ceph", "squid"),
                               ("ceph_check", "unobserved"), ("image", release.native_env.IMAGE)):
                (folder / "result.json").write_text(json.dumps(good | {key: wrong}))
                with self.subTest(key=key), self.assertRaisesRegex(ValueError, "release check"):
                    release.evaluate(plan, root, SHA, "replay", 7, 1)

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


class Representative(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = release.planner.load_catalog_document()
        cls.source = (release.planner.ROOT / "tools/automatic_native.py").read_bytes()

    def build(self, count=2, source=None, selectors=()):
        with mock.patch("subprocess.run", return_value=SimpleNamespace(
                returncode=0, stdout=self.source if source is None else source)) as read:
            plan = release.build(SHA, self.catalog, "representative", selectors, count)
            read.assert_called_once_with(["git", "show", SHA + ":tools/automatic_native.py"], capture_output=True)
        plan["execution"] = dict(controller=CONTROLLER, event="workflow_dispatch", mode="representative",
                                 stage="full", tested=SHA, run_id="7")
        return plan

    def test_candidate_only_literal_exact_rows_and_shared_limits(self):
        plan = self.build(10, self.source + b"\nraise RuntimeError()")
        self.assertEqual(set(plan["representatives"]), {"control", "osd", "mds"})
        self.assertEqual(plan["fixed"], [])
        self.assertEqual(plan["job_minutes"], 1350)
        preview = release.representative_preview(plan)
        self.assertIn(SHA, preview)
        entries = [json.loads(line) for line in preview.splitlines()[2:]]
        self.assertEqual(len(entries), 30)
        for entry in entries:
            batch = plan["batches"][entry["batch"]]
            self.assertEqual(entry["repetition"], entry["batch"] + 1)
            self.assertEqual(entry["matrix"], batch["include"][entry["index"]])
            self.assertEqual(entry["matrix"]["scenario"], plan["representatives"][entry["area"]])
            self.assertEqual(entry["image"], release.native_env.IMAGE)
        for count in (0, 11):
            with self.assertRaisesRegex(ValueError, "repetitions"):
                self.build(count)
        for limit, message in (("MAX_JOBS", "100 jobs"), ("MAX_MINUTES", "3000 job-minutes")):
            with mock.patch.object(release, limit, 5), self.assertRaisesRegex(ValueError, message):
                self.build()
        with self.assertRaisesRegex(ValueError, "selectors"):
            self.build(selectors=["all"])
        with self.assertRaisesRegex(ValueError, "manual dispatch"):
            release.bind_execution(dict(plan["execution"], event="push"), SHA, "representative")
        with self.assertRaisesRegex(ValueError, "no release coverage"):
            release.coverage(plan, "")

    def test_missing_duplicate_and_nonliteral_selections(self):
        for source, error in (
                (b"", "missing EXTENDED"),
                (self.source + b"\nEXTENDED = {}", "ambiguous EXTENDED"),
                (b"EXTENDED = {}", "missing representative for control"),
                (b'EXTENDED = {"mds":"a","mds":"b"}', "ambiguous representative for mds"),
                (b'EXTENDED = {"control":"a","osd":"a"}', "ambiguous shared"),
                (b'EXTENDED = {"osd":selector()}', "literal scenario"),
                (self.source.replace(b"mon-mgr.aes256k.ip4", b"group:mon-mgr"), "missing control scenario")):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                self.build(source=source)

    def test_observations_cleanup_and_history_isolation(self):
        plan = self.build()
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            args = SimpleNamespace(plan=root / "plan.json", sha=SHA, run=7, attempt=2,
                                   results=root, mode="representative")
            args.plan.write_text(json.dumps(plan))
            folders = {}
            for batch in plan["batches"]:
                for index, job in enumerate(batch["include"]):
                    record = dict(result(job["scenario"]), image=release.native_env.IMAGE, controller_sha=CONTROLLER,
                                  pulled_image_arch="amd64", go_version="1.27.5", image_id="sha256:" + "1" * 64,
                                  test_result="passed", native_cleanup="verified")
                    folder = write(root, batch["batch"], record, index)
                    folders[batch["batch"], index] = folder
                    (folder / "cleanup-inventory.json").write_text('{"verdict":"verified"}')

            index = 0
            folder = folders[1, index]
            record = json.loads((folder / "result.json").read_text())
            # Exercise the actual scheduled writer with a prior observation.
            prior = dict(schema=scenario_history.SCHEMA, run_id=6, attempt=1, job="native",
                         profiles=[record["scenario"]], config=None, tests={"api/TestPrior": "PASS"},
                         phases=dict(result="success", test_result="passed", test_evidence="completed"))
            scenario_history.ingest(root, [prior], (6, 1))
            counters = {record["scenario"]: 1}

            def judge():
                with mock.patch.dict(os.environ, RELEASE_EXECUTION=json.dumps(plan["execution"])), \
                        redirect_stdout(output), mock.patch.object(scenario_history, "publish") as publish, \
                        mock.patch.object(scenario_history, "ingest") as ingest:
                    try:
                        release.verdict(args)
                    finally:
                        publish.assert_not_called()
                        ingest.assert_not_called()
                        self.assertEqual(json.loads((root / "summary.json").read_text())["periodic_counts"], counters)

            output = io.StringIO()
            judge()
            self.assertEqual(output.getvalue().count("r1/a1 passed (cleanup verified), r2/a1 passed"), 3)
            with self.assertRaisesRegex(ValueError, "only the scheduled"):
                scenario_history.require_periodic_source(dict(GITHUB_EVENT_NAME="workflow_dispatch"))
            workflow = (release.planner.ROOT / release.WORKFLOW).read_text()
            self.assertNotIn("scenario_history", workflow)
            self.assertNotIn("contents: write", workflow)
            self.assertIn("release_retry: ${{ needs.plan.outputs.mode == 'qualify' }}", workflow)

            inventory = folder / "cleanup-inventory.json"
            inventory.unlink()
            with self.assertRaisesRegex(ValueError, "cleanup missing"):
                judge()
            inventory.write_text('{"verdict":"inconclusive"}')
            (folder / "result.json").write_text(json.dumps(dict(record, native_cleanup="inconclusive")))
            with self.assertRaisesRegex(ValueError, "cleanup inconclusive"):
                judge()
            inventory.write_text('{"verdict":"verified"}')
            (folder / "result.json").write_text(json.dumps(dict(record, image_id="unobserved")))
            with self.assertRaisesRegex(ValueError, "r2/a1 incomplete"):
                judge()
            (folder / "result.json").write_text(json.dumps(record))
            # A failed first round and a rerun on a different image remain separate observations.
            first = folders[0, index]
            (first / "result.json").write_text(json.dumps(dict(
                record, accepted=False, result="failure", test_result="failed")))
            retry = write(root, 0, dict(record, run_attempt=2, image_id="sha256:" + "2" * 64), index)
            (retry / inventory.name).write_bytes(inventory.read_bytes())
            output = io.StringIO()
            with self.assertRaisesRegex(ValueError, "r1/a1 incomplete or failed"):
                judge()
            self.assertIn("r1/a1 failed (cleanup verified), r2/a1 passed", output.getvalue())
            self.assertIn("2" * 64 + "` — r1/a2 passed", output.getvalue())

            # A runner lost before recording leaves no cleanup evidence either.
            (first / "result.json").unlink()
            (first / inventory.name).unlink()
            output = io.StringIO()
            with self.assertRaisesRegex(ValueError, "r1/a1 no result"):
                judge()
            self.assertIn("r1/a1 no result", output.getvalue())
            self.assertIn("r1/a2 passed (cleanup verified)", output.getvalue())
            self.assertNotIn("r2/a2 no result", output.getvalue())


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
                           ("display_title", "representative " + SHA),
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
