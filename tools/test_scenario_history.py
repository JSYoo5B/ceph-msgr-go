import copy
from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import named_artifacts
import native_terminal
import periodic
import periodic_plan
import scenario_history as history
import windows_interop

ROOT = Path(__file__).resolve().parents[1]
SOURCE = dict(commit="a" * 40, tree="b" * 40, controller="c" * 40)
IMAGE = "registry.example/fixture:v20.2.4@sha256:" + "3" * 64
IMAGE_ID = "sha256:" + "4" * 64
TEST = "api/TestNative"
JOB = dict(scenario="suite.a", scenarios="suite.a suite.b", runtime="host", mode="secure")
PLAN = dict(batch_ids=[0], batches=[dict(batch=0, include=[JOB])], fixed=["race", "windows-ceph"])


def row(attempt, status="FAIL", *, run=17, source=SOURCE, **changes):
    report = dict(scenarios=["suite.a", "suite.b"], image=IMAGE, image_id=IMAGE_ID,
                  arch="amd64", go_version="1.27.5", tests={TEST: status}, inputs={})
    report.update(changes)
    return history.normalize((run, attempt, "native"), source, report, JOB, {
        "result": "failure" if status == "FAIL" else "success",
        "test_evidence": "completed", "test_result": "failed" if status == "FAIL" else "passed"})


class HistoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_recorded_native_failure_is_bound_to_job_and_source(self):
        env = dict(TESTED_SHA=SOURCE["commit"], CONTROLLER_SHA=SOURCE["controller"],
                   RUN_ID="17", RUN_ATTEMPT="1", SCENARIO="suite.a", SCENARIOS=JOB["scenarios"],
                   RESULT="failure", TEST_OUTCOME="failure", IMAGE=IMAGE, PULLED_IMAGE_ID=IMAGE_ID,
                   PULLED_IMAGE_ARCH="amd64", RUNNER_ARCH="X64", GO_VERSION="1.27.5",
                   PREPARATION="image_load failure success\nimage_pull success success")
        (self.root / "expected-tests.json").write_text(json.dumps(
            {"selector": "", "expected": [["api", "TestNative"], ["api", "TestLater"]]}))
        (self.root / "ceph-tests.log").write_text(
            "Running Ceph test suite: api\n--- FAIL: TestNative (1s)\n    private details\n")
        native_terminal.record(env, self.root)
        target = self.root / "scenario-17-1-0-0-suite.a"
        with patch("subprocess.check_output", return_value=target.name):
            named_artifacts.collect(self.root / "scenario-result", self.root, "scenario", 17)
        observed, = history.incoming(self.root, SOURCE, 17, 1, PLAN)
        self.assertEqual(observed["config"], row(1)["config"])
        self.assertEqual(observed["phases"]["test_evidence"], "partial")
        self.assertEqual(observed["phases"]["prepare_image_load"], "success")
        self.assertEqual(observed["tests"], {TEST: "FAIL"})
        self.assertEqual(set(observed["inputs"]), {"result", "tests"})
        self.assertNotIn("private details", history.canonical(observed))
        with self.assertRaisesRegex(ValueError, "dispatch"):
            list(history.incoming(self.root, dict(SOURCE, commit="d" * 40), 17, 1, PLAN))
        self.assertEqual(list(history.incoming(self.root, dict(SOURCE, commit="d" * 40),
                                               17, 1, PLAN, prior=True)), [])
        target.rename(self.root / "scenario-17-1-0-0-wrong")
        with self.assertRaisesRegex(ValueError, "unexpected scenario"):
            list(history.incoming(self.root, SOURCE, 17, 1, PLAN))

    def test_distinct_failure_signatures_and_late_success(self):
        failed = row(1)
        different = row(2, tests={TEST: "FAIL", "api/TestOther": "FAIL"})
        for rows, expected in [
            ([failed], "insufficient_samples"),
            ([row(1, "PASS"), row(2, "PASS")], "confirmed_pass"),
            ([failed, row(2)], "deterministic_failure"),
            ([failed, different], "confirmed_fail"),
            ([failed, row(2, "PASS")], "suspected_intermittent"),
        ]:
            stats = history.classify(rows)["configs"][failed["config"]]["tests"][TEST]
            self.assertEqual(stats["classification"], expected)
            if stats["failed"]:
                self.assertEqual(stats["first_failure"], (17, 1))

    def test_failure_notices_count_only_earlier_observed_identical_configurations(self):
        fail = row(12)
        cancelled = row(5)
        cancelled["phases"]["result"] = "cancelled"
        rows = [row(14), fail, row(1), row(2, "PASS"), row(3, "SKIP"), row(4, tests={}),
                cancelled, row(6, arch="arm64"), row(7, image_id="unobserved"), row(8, matched=False),
                row(9, go_version="1.26.8"), row(10, image_id="sha256:" + "9" * 64),
                row(11, scenarios=["suite.b"])]
        original = copy.deepcopy(rows)
        with redirect_stdout(io.StringIO()) as out:
            groups = history.classify(rows, {(17, 12)})["configs"]
        self.assertIn("api/TestNative failed 1/2 earlier same-config attempts", out.getvalue())
        self.assertEqual(groups[fail["config"]]["tests"][TEST]["failed"], 3)
        self.assertEqual(rows, original)
        self.assertNotIn(None, groups)
        self.assertEqual(len(groups), 5)

    def test_windows_failed_parent_and_race_skip(self):
        name, suites = windows_interop.PROFILES[0]
        suite, names, _ = suites[0]
        folder = self.root / "ceph-windows-diagnostics/run-abc"
        (folder / "fixture-1").mkdir(parents=True)
        (folder / "fixtures.json").write_text(json.dumps([dict(
            row=name, cleanup_complete=True, image_id=IMAGE_ID, profile=dict(image=IMAGE, architecture="amd64"))]))
        package = windows_interop.MODULE + "/" + windows_interop.SUITE_PACKAGES[suite]
        events = [dict(Package=package, Test=test, Action=action) for test, action in (
            (names[0], "run"), (names[0] + "/child", "fail"), (names[0], "fail"), (names[1], "run"))]
        (folder / "fixture-1" / (suite + "-tests.jsonl")).write_text("\n".join(map(json.dumps, events)))
        (self.root / "ceph-diagnostics").mkdir()
        (self.root / "ceph-diagnostics/fixture-manifest.json").write_text(json.dumps(
            dict(image=IMAGE, image_id=IMAGE_ID, architecture="amd64")))
        (self.root / "ceph-tests.log").write_text("Running Ceph test suite: api\n--- SKIP: TestRace (1s)\n")
        for kind in ("windows-ceph", "race"):
            with patch.dict(os.environ, dict(RUNNER_TEMP=str(self.root), TESTED_SHA=SOURCE["commit"],
                                             GITHUB_RUN_ID="17", GITHUB_RUN_ATTEMPT="1",
                                             GO_VERSION="1.27.5", RESULT="failure", TEST_RESULT="failure")):
                history.platform(kind)
            staging = self.root / "platform-history"
            dest = staging / ("platform-history-17-1-" + kind)
            dest.mkdir(parents=True)
            (self.root / "platform-history.json").rename(dest / "platform-history.json")

        # A single match is unpacked flat. A pair retains both directory names.
        single_root = self.root / "single"
        with patch("subprocess.check_output", return_value=dest.name):
            named_artifacts.collect(dest, single_root, "platform-history", 17)
        single, = history.incoming(single_root, SOURCE, 17, 1, PLAN)
        self.assertEqual(single["tests"], {"api/TestRace": "SKIP"})
        (single_root / dest.name).rename(dest)
        with patch("subprocess.check_output", return_value="\n".join(path.name for path in staging.iterdir())):
            named_artifacts.collect(staging, self.root, "platform-history", 17)
        race, windows = history.incoming(self.root, SOURCE, 17, 1, PLAN)
        self.assertEqual(race["tests"], {"api/TestRace": "SKIP"})
        self.assertEqual(windows["tests"], {suite + "/" + names[0]: "FAIL"})
        self.assertEqual(windows["phases"]["native_cleanup"], "verified")
        self.assertTrue(windows["config"])
        self.assertNotEqual(windows["config"], race["config"])

        path = self.root / "platform-history-17-1-race/platform-history.json"
        original = json.loads(path.read_bytes())
        for field, value in (("run_id", 18), ("attempt", 2), ("job", "windows-ceph")):
            path.write_text(json.dumps(dict(original, **{field: value})))
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "platform artifact"):
                list(history.incoming(self.root, SOURCE, 17, 1, PLAN))

    def test_scheduling_counts_require_a_completed_native_observation(self):
        partial, cancelled = row(1), row(2)
        partial["phases"]["test_evidence"] = "partial"
        cancelled["phases"]["result"] = "cancelled"
        rows = [partial, cancelled, row(3, "SKIP"), dict(row(4), job="race"), row(5), row(6, "PASS")]
        self.assertEqual(history.classify(rows)["periodic_counts"], {"suite.a": 2, "suite.b": 2})

    def test_writer_retry_annotates_recovered_failure_only_once(self):
        with redirect_stdout(io.StringIO()) as out:
            history.ingest(self.root, [row(1, "PASS"), row(2)], (17, 3))
            history.ingest(self.root, [row(1, "PASS"), row(2)], (17, 4))
        self.assertEqual(out.getvalue().count("failed 0/1 earlier"), 1)
        self.assertIn("attempt 2", out.getvalue())

    def test_orphan_publication_and_replay_against_real_git(self):
        remote = str(self.root / "bare.git")
        subprocess.run(["git", "init", "-q", "--bare", remote], check=True)

        self.assertEqual(periodic.counters(remote), {})

        def git(*args):
            return subprocess.check_output(["git", "-C", remote, *args], text=True).strip()

        with redirect_stdout(io.StringIO()):
            history.publish(remote, [row(1)], (17, 1))
            first = git("rev-parse", history.REF)
            self.assertEqual(git("rev-list", "--parents", history.REF), first)
            history.publish(remote, [row(1)], (17, 1))
            self.assertEqual(git("rev-parse", history.REF), first)
            history.publish(remote, [row(1), row(2, "PASS")], (17, 3))
            self.assertEqual(git("rev-parse", history.REF + "^"), first)
            self.assertEqual(periodic.counters(remote), {"suite.a": 2, "suite.b": 2})
            before = git("rev-parse", history.REF)
            with self.assertRaisesRegex(ValueError, "conflicting"):
                history.publish(remote, [row(1, "PASS")], (17, 3))
            self.assertEqual(git("rev-parse", history.REF), before)
            self.assertEqual(git("ls-tree", "--name-only", "-r", history.REF).splitlines(),
                             ["runs/17-1.json", "runs/17-2.json", "summary.json"])
            summary = json.loads(git("show", history.REF + ":summary.json"))
            stats = summary["configs"][row(1)["config"]]["tests"][TEST]
            self.assertEqual(stats["classification"], "suspected_intermittent")
            self.assertEqual(stats["first_failure"], [17, 1])

    def test_full_rerun_without_any_attempt_one_artifacts(self):
        remote = str(self.root / "example.git")
        subprocess.run(["git", "init", "-q", "--bare", remote], check=True)
        data = (json.dumps(PLAN, separators=(",", ":")) + "\n").encode()
        env = dict(PERIODIC_DEFAULT_BRANCH="main", GITHUB_REF="refs/heads/main", GITHUB_REPOSITORY="example",
                   GITHUB_SERVER_URL=str(self.root), GITHUB_SHA=SOURCE["commit"],
                   GITHUB_RUN_ID="17", GITHUB_RUN_ATTEMPT="1", GITHUB_EVENT_NAME="schedule")
        path = self.root / "native-plan.json"

        def command(action):
            with patch("sys.argv", ["periodic_plan", action, str(path)]):
                periodic_plan.main()

        with patch.dict(os.environ, env, clear=False), patch.object(history, "require_protection") as rules:
            path.write_bytes(data)
            command("freeze")
            rules.assert_called_once_with("example")
            path.unlink()
            self.assertEqual(periodic.counters(remote), {})
            history.publish(remote, [row(1, "PASS")], (17, 1))
            os.environ["GITHUB_RUN_ATTEMPT"] = "2"
            with self.assertRaisesRegex(ValueError, "attempt one"):
                command("freeze")
            command("recover")
            self.assertEqual(path.read_bytes(), data)
            os.environ["EXPECTED_PLAN_DIGEST"] = hashlib.sha256(data).hexdigest()
            command("recover")
            history.publish(remote, [row(2, "PASS")], (17, 2))
            self.assertEqual(periodic.counters(remote), {"suite.a": 2, "suite.b": 2})
            os.environ.update(PERIODIC_DEFAULT_BRANCH="develop", GITHUB_REF="refs/heads/develop",
                              GITHUB_RUN_ID="18", GITHUB_RUN_ATTEMPT="1", GITHUB_EVENT_NAME="workflow_dispatch")
            command("freeze")
            self.assertEqual(periodic.counters(remote), {"suite.a": 2, "suite.b": 2})
            os.environ.update(GITHUB_RUN_ID="20", GITHUB_EVENT_NAME="schedule", GITHUB_SHA="d" * 40)
            command("freeze")
            output = self.root / "gate"
            with patch.dict(os.environ, GITHUB_OUTPUT=str(output)), patch("sys.argv", ["periodic", "gate"]), \
                    patch.object(periodic, "release_active", return_value=True), redirect_stdout(io.StringIO()):
                periodic.main()
            self.assertEqual(output.read_text(), "deferred=true\n")
            self.assertEqual(periodic.counters(remote), {"suite.a": 2, "suite.b": 2})
            path.unlink()
            os.environ["GITHUB_RUN_ATTEMPT"] = "2"
            command("recover")
            self.assertEqual(path.read_bytes(), data)
            observation = row(2, "PASS", run=20, source=dict(SOURCE, commit="d" * 40, controller="d" * 40))
            history.publish(remote, [observation], (20, 2))
            self.assertEqual(periodic.counters(remote), {"suite.a": 3, "suite.b": 3})
            with self.assertRaisesRegex(ValueError, "conflicting"):
                history.publish(remote, [row(1)], (17, 1))
            os.environ.update(GITHUB_REF="refs/heads/topic", GITHUB_RUN_ATTEMPT="1")
            with self.assertRaisesRegex(ValueError, "default branch"):
                command("freeze")

        sha = SOURCE["commit"]
        periodic_plan.freeze(remote, 17, sha, data)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            periodic_plan.freeze(remote, 17, sha, data.replace(b"suite.b", b"suite.c"))
        for wrong_sha, digest in (("e" * 40, None), (sha, "0" * 64)):
            with self.assertRaisesRegex(ValueError, "identity mismatch"):
                periodic_plan.recover(remote, 17, wrong_sha, digest)
        with self.assertRaises(subprocess.CalledProcessError):
            periodic_plan.recover(remote, 19, sha)
        self.assertEqual(periodic_plan.recover(remote, 17, sha), data)

    def test_periodic_source_before_and_after_cutover(self):
        for branch, other in (("main", "develop"), ("develop", "main")):
            env = dict(PERIODIC_DEFAULT_BRANCH=branch, GITHUB_REF=f"refs/heads/{branch}",
                       GITHUB_EVENT_NAME="schedule")
            history.require_periodic_source(env)
            manual = dict(env, GITHUB_EVENT_NAME="workflow_dispatch")
            history.require_periodic_source(manual, allow_manual=True)
            with self.assertRaises(ValueError):
                history.require_periodic_source(manual)
            for invalid in (dict(env, GITHUB_REF=f"refs/heads/{other}"),
                            dict(env, GITHUB_EVENT_NAME="pull_request"),
                            dict(env, PERIODIC_DEFAULT_BRANCH="topic", GITHUB_REF="refs/heads/topic")):
                for manual_allowed in (True, False):
                    with self.assertRaises(ValueError):
                        history.require_periodic_source(invalid, allow_manual=manual_allowed)
            with patch.dict(os.environ, env), patch("scenario_history.subprocess.check_output",
                                                    side_effect=[branch, "deletion\nnon_fast_forward", other]):
                history.require_protection("example/native")
                with self.assertRaisesRegex(ValueError, "no longer"):
                    history.require_protection("example/native")

    def test_only_protected_scheduled_history_may_publish(self):
        rules = json.loads((ROOT / ".github/rulesets/scenario-history.json").read_text())
        self.assertEqual(rules["conditions"]["ref_name"], {"include": [history.REF], "exclude": []})
        self.assertEqual({rule["type"] for rule in rules["rules"]}, {"deletion", "non_fast_forward"})
        self.assertEqual((rules["enforcement"], rules["bypass_actors"]), ("active", []))
        with patch.dict(os.environ, dict(GITHUB_EVENT_NAME="schedule", GITHUB_REF="refs/heads/main",
                                         GITHUB_REPOSITORY="example/native", PERIODIC_DEFAULT_BRANCH="main",
                                         GITHUB_SHA="a" * 40, TESTED_SHA="a" * 40, CONTROLLER_SHA="a" * 40)), patch("sys.argv", ["history", "publish"]), \
                patch("scenario_history.subprocess.check_output", side_effect=["main\n", "deletion\n"]) as api:
            with self.assertRaisesRegex(ValueError, "ruleset"):
                history.main()
            self.assertIn("repos/example/native/rules/branches/scenario-history", api.call_args.args[0])
            os.environ["GITHUB_EVENT_NAME"] = "workflow_dispatch"
            with self.assertRaisesRegex(ValueError, "only the scheduled"):
                history.main()
            self.assertEqual(api.call_count, 2)
        workflow = (ROOT / ".github/workflows/periodic.yml").read_text()
        before, writer = workflow.split("\n  history:\n")
        prepare, planner = before.split("\n  plan:\n")
        planner, consumers = planner.split("\n  ceph:\n")
        self.assertNotIn("contents: write", prepare + consumers)
        self.assertEqual(planner.count("contents: write"), 1)
        self.assertIn("PERIODIC_DEFAULT_BRANCH: ${{ github.event.repository.default_branch }}", prepare)
        self.assertIn("ref: ${{ github.workflow_sha }}", planner)
        self.assertIn("persist-credentials: false", planner)
        self.assertNotIn("setup-go", planner)
        self.assertIn("tools/periodic_plan.py freeze", planner)
        self.assertIn("ref: ${{ github.workflow_sha }}", writer)
        self.assertIn("persist-credentials: false", writer)
        self.assertIn("run: python3 tools/scenario_history.py publish", writer)
        for kind, step in (("scenario", "scenario_download"), ("platform-history", "platform_history_download")):
            failed = f"        if: steps.{step}.outcome == 'failure'\n"
            first, discard, second = writer.split(f"        id: {step}\n")[1].split(failed)
            second = second.split("\n      - ")[0]
            self.assertTrue(first.startswith("        continue-on-error: true\n"))
            self.assertIn(f'rm -rf "$RUNNER_TEMP/{kind}"\n', discard)
            for download in (first, second):
                self.assertIn(f"pattern: {kind}-${{{{ github.run_id }}}}-*\n"
                              f"          path: ${{{{ runner.temp }}}}/{kind}", download)
        # Only the first downloads may fail without stopping publication.
        self.assertEqual(writer.count("continue-on-error"), 2)
        self.assertIn("        if: failure()\n", writer.split("scenario_history.py publish\n")[1])
        self.assertIn("contents: write", writer)
