import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import scenario_plan
import windows_interop as verifier
from test_product_dependencies import graph_output, product_graph


PACKAGE = "github.com/JSYoo5B/ceph-msgr-go/integration"
POPEN = subprocess.Popen
REQUIRED = ("TestMonTransport", "TestMgrTransport")


def event(action, test=None, **fields):
    value = {"Action": action, "Package": PACKAGE}
    if test is not None:
        value["Test"] = test
    value.update(fields)
    return json.dumps(value)


def successful_transcript():
    # Deliberately independent of the driver's suite list: these are the
    # externally reported events that its evidence gate must require.
    return [event("start"), event("run", REQUIRED[0]),
            event("output", REQUIRED[0], Output="MON response verified\n"),
            event("pass", REQUIRED[0]), event("run", REQUIRED[1]),
            event("pass", REQUIRED[1]), event("pass")]


class FixtureProviderTest(unittest.TestCase):
    def test_report_names_the_module_the_fixture_reports(self):
        module = "github.com/JSYoo5B/ceph-testcontainers-go"
        self.assertEqual(verifier.fixture_provider({"provider": module, "provider_version": "v0.4.0"}), module + "@v0.4.0")
        # A development build records no release version; none is invented.
        self.assertEqual(verifier.fixture_provider({"provider": module, "provider_version": ""}), module)
        for manifest in ({}, {"provider": module}, {"provider": "", "provider_version": "v0.4.0"},
                         {"provider": module, "provider_version": None}):
            with self.subTest(manifest=manifest), self.assertRaises(RuntimeError):
                verifier.fixture_provider(manifest)


class RequiredPassesTest(unittest.TestCase):
    def test_complete_run_accepts_passed_subtests_and_returns_required_tests(self):
        lines = successful_transcript()
        lines[5:5] = [event("run", REQUIRED[1] + "/concurrent"),
                      event("pause", REQUIRED[1] + "/concurrent"),
                      event("cont", REQUIRED[1] + "/concurrent"),
                      event("pass", REQUIRED[1] + "/concurrent")]
        self.assertEqual(verifier.required_passes(lines, PACKAGE, REQUIRED), list(REQUIRED))

    def test_zero_exit_evidence_cannot_substitute_for_executed_tests(self):
        transcripts = {
            "all opt-in tests skipped": [event("skip", name) for name in REQUIRED] + [event("pass")],
            "selector matched nothing": [event("start"), event("pass")],
            "one required test missing": [event("pass", REQUIRED[0]), event("pass")],
            "only subtests passed": [event("pass", name + "/child") for name in REQUIRED] + [event("pass")],
            "no events": [],
        }
        for reason, lines in transcripts.items():
            with self.subTest(reason=reason), self.assertRaises(ValueError):
                verifier.required_passes(lines, PACKAGE, REQUIRED)

    def test_package_success_is_required_once_and_cannot_mask_failure(self):
        passed_tests = [event("pass", name) for name in REQUIRED]
        endings = {
            "missing package outcome": [],
            "package failure": [event("fail")],
            "package skipped": [event("skip")],
            "duplicated package pass": [event("pass"), event("pass")],
            "failure then pass": [event("fail"), event("pass")],
            "pass then failure": [event("pass"), event("fail")],
        }
        for reason, ending in endings.items():
            with self.subTest(reason=reason), self.assertRaises(ValueError):
                verifier.required_passes(passed_tests + ending, PACKAGE, REQUIRED)

    def test_each_required_test_must_have_one_unambiguous_pass(self):
        for actions in (("skip",), ("fail",), ("pass", "pass"),
                        ("skip", "pass"), ("fail", "pass"), ("pass", "fail")):
            lines = [event(action, REQUIRED[0]) for action in actions]
            lines += [event("pass", REQUIRED[1]), event("pass")]
            with self.subTest(actions=actions), self.assertRaises(ValueError):
                verifier.required_passes(lines, PACKAGE, REQUIRED)

    def test_failed_or_skipped_child_is_not_hidden_by_parent_pass(self):
        for action in ("fail", "skip"):
            for name in (REQUIRED[0] + "/child", "TestUnexpected"):
                lines = [event(action, name)] + successful_transcript()
                with self.subTest(action=action, name=name), self.assertRaises(ValueError):
                    verifier.required_passes(lines, PACKAGE, REQUIRED)

    def test_malformed_or_foreign_events_invalidate_otherwise_passing_run(self):
        foreign = json.loads(event("pass", REQUIRED[0]))
        foreign["Package"] = "github.com/JSYoo5B/ceph-msgr-go/client/control"
        missing_package = json.loads(event("output", REQUIRED[0]))
        del missing_package["Package"]
        for invalid in ("", "not JSON", "{", "[]", "null", '"pass"',
                        json.dumps(foreign), json.dumps(missing_package)):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                verifier.required_passes([invalid] + successful_transcript(), PACKAGE, REQUIRED)


class ProxyEndpointTest(unittest.TestCase):
    def test_windows_loopback_and_port_boundaries(self):
        for port in (1, 40000, 65535):
            value = "127.0.0.1:" + str(port)
            with self.subTest(port=port):
                self.assertEqual(verifier.proxy_endpoint(" \t" + value + "\r\n"), value)

    def test_rejects_other_hosts_and_invalid_or_injected_ports(self):
        values = (
            "0.0.0.0:40000", "192.0.2.1:40000", "127.0.0.2:40000",
            "localhost:40000", "[::1]:40000", "http://127.0.0.1:40000",
            "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:100000",
            "127.0.0.1:-1", "127.0.0.1:+1", "127.0.0.1:1.5",
            "127.0.0.1:４００００", "127.0.0.1:", "127.0.0.1", "",
            "127.0.0.1:40000/path", "127.0.0.1:40000\n127.0.0.1:33300",
            "127.0.0.1:40000; ignored", "127.0.0.1:40000\x00",
        )
        for value in values:
            with self.subTest(value=value), self.assertRaises(ValueError):
                verifier.proxy_endpoint(value)


class EvidenceIsolationTest(unittest.TestCase):
    def test_repeated_invocations_cannot_reuse_an_earlier_success_report(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "evidence"
            first = verifier.new_evidence_directory(base)
            (first / "verification.json").write_text('{"cleanup_complete":true}\n', encoding="utf-8")
            second = verifier.new_evidence_directory(base)
            (second / "failure.json").write_text('{"error":"setup failed"}\n', encoding="utf-8")
            self.assertNotEqual(first, second)
            self.assertFalse((second / "verification.json").exists())
            self.assertFalse((first / "failure.json").exists())
            self.assertEqual(json.loads((first / "verification.json").read_text()), {"cleanup_complete": True})


class NativeEnvironmentTest(unittest.TestCase):
    def test_non_windows_host_cannot_claim_native_windows_execution(self):
        for platform in ("darwin", "linux", "cygwin", "msys"):
            with self.subTest(platform=platform), mock.patch.object(verifier.sys, "platform", platform):
                with self.assertRaises(RuntimeError):
                    verifier.native_environment()

    def test_windows_selectors_are_scrubbed_and_native_toolchain_is_forced(self):
        inherited = {
            "PATH": "test-toolchain-path", "RUNNER_TEMP": "test-output-directory",
            "UNRELATED_SETTING": "preserved", "CEPH_MSGR": "not a fixture selector",
            "CEPH_MSGR_TEST_MODE_REJECTION": "mgr", "CEPH_MSGR_MONITORS": "192.0.2.1:3300",
            "CEPH_MSGR_STRESS_DURATION": "1h", "CEPH_MSGR_IDENTITY": "client.unrelated",
            "CGO_ENABLED": "1", "GOTOOLCHAIN": "auto", "GOOS": "linux", "GOARCH": "arm64",
        }
        with mock.patch.object(verifier.sys, "platform", "win32"), mock.patch.dict(os.environ, inherited, clear=True):
            env = verifier.native_environment()
            self.assertFalse(any(name.startswith("CEPH_MSGR_") for name in env))
            self.assertEqual({name: env[name] for name in ("CGO_ENABLED", "GOTOOLCHAIN", "GOOS", "GOARCH")},
                             {"CGO_ENABLED": "0", "GOTOOLCHAIN": "local", "GOOS": "windows", "GOARCH": "amd64"})
            for name in ("PATH", "RUNNER_TEMP", "UNRELATED_SETTING", "CEPH_MSGR"):
                self.assertEqual(env[name], inherited[name])
            self.assertEqual(dict(os.environ), inherited)
            env["UNRELATED_SETTING"] = "changed copy"
            self.assertEqual(os.environ["UNRELATED_SETTING"], "preserved")


class StartupPolicyTest(unittest.TestCase):
    def run_until_build(self, graph):
        commands = []

        class BuildReached(Exception):
            pass

        def execute(args, **kwargs):
            commands.append(args)
            if args[:3] == ["go", "env", "-json"]:
                values = {"GOHOSTOS": "windows", "GOHOSTARCH": "amd64", "GOOS": "windows",
                          "GOARCH": "amd64", "CGO_ENABLED": "0", "GOWORK": "off"}
                output = json.dumps({name: values[name] for name in args[3:]})
            elif args[:2] == ["go", "list"]:
                self.assertEqual(kwargs["env"]["CGO_ENABLED"], "0")
                self.assertEqual(args[-1], "./...")
                output = graph_output(graph)
            elif args == ["git", "rev-parse", "HEAD"]:
                output = "a" * 40
            elif args == ["go", "version"]:
                output = "go version go1.27.0 windows/amd64"
            elif args[:3] == ["go", "test", "-c"]:
                raise BuildReached()
            else:
                self.fail("unexpected startup command: " + str(args))
            return subprocess.CompletedProcess(args, 0, stdout=output)

        with tempfile.TemporaryDirectory() as directory:
            with mock.patch.object(verifier.sys, "platform", "win32"):
                with mock.patch.object(verifier, "command", side_effect=execute):
                    with mock.patch.object(verifier.subprocess, "Popen") as start:
                        with self.assertRaises((BuildReached, RuntimeError)) as raised:
                            verifier.run("test-distro", Path(directory))
                        start.assert_not_called()
        return raised.exception, commands

    def test_approved_graph_reaches_native_test_compilation(self):
        error, commands = self.run_until_build(product_graph())
        self.assertEqual(type(error).__name__, "BuildReached")
        self.assertTrue(any(args[:3] == ["go", "test", "-c"] for args in commands))

    def test_unapproved_module_and_native_sources_stop_before_build_or_wsl(self):
        unknown = product_graph() + [{"ImportPath": "example.com/unapproved/client",
                                     "Module": {"Path": "example.com/unapproved", "Version": "v1.0.0"}}]
        native = product_graph()
        native[-1]["CgoFiles"] = ["native.go"]
        for graph, reason in ((unknown, "unexpected external module"),
                              (native, "native source dependencies")):
            with self.subTest(reason=reason):
                error, commands = self.run_until_build(graph)
                self.assertIn(reason, str(error))
                self.assertFalse(any(args[:3] == ["go", "test", "-c"] for args in commands))


class CommandDiagnosticsTest(unittest.TestCase):
    def test_download_progress_is_logged_outside_the_dependency_graph(self):
        progress = "go: downloading github.com/klauspost/compress v1.18.7"
        graph = graph_output(product_graph())
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "bootstrap.log"

            def execute(args, *, capture):
                if args[:2] == ["go", "env"]:
                    return subprocess.CompletedProcess(args, 0, stdout='{"CGO_ENABLED":"0","GOWORK":"off"}')
                self.assertEqual(args[:2], ["go", "list"])
                script = "import sys; print(sys.argv[1], file=sys.stderr); print(sys.argv[2])"
                return verifier.command([sys.executable, "-c", script, progress, graph],
                                        cwd=directory, env=os.environ, capture=capture, log=log)

            evidence = verifier.product_dependencies.check(execute)
            self.assertEqual(evidence["external_modules"],
                             [{"path": "github.com/klauspost/compress", "version": "v1.18.7"}])
            _, output = log.read_text(encoding="utf-8").split("\n", 1)
            self.assertIn(progress, output)
            self.assertIn(graph, output)

    def test_failed_command_preserves_combined_output_before_raising(self):
        args = ["wsl.exe", "--distribution", "test fixture", "--", "bash", "fixture.sh"]
        combined = "fixture setup started\nWSL could not start the distribution\n"
        result = subprocess.CompletedProcess(args, 23, stdout="fixture setup started\n",
                                             stderr="WSL could not start the distribution\n")
        console = io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "bootstrap.log"
            log.write_text("earlier successful step\n", encoding="utf-8")
            with mock.patch.object(verifier.subprocess, "run", return_value=result) as run:
                with contextlib.redirect_stdout(console), self.assertRaises(subprocess.CalledProcessError) as raised:
                    verifier.command(args, cwd=directory, env={"CGO_ENABLED": "0"},
                                     timeout=17, capture=True, log=log)
            self.assertEqual(raised.exception.returncode, 23)
            self.assertEqual(raised.exception.cmd, args)
            self.assertEqual(raised.exception.output + raised.exception.stderr, combined)
            self.assertEqual(console.getvalue(), combined)
            recorded = log.read_text(encoding="utf-8")
            prefix, command, output = recorded.split("\n", 2)
            self.assertEqual(prefix, "earlier successful step")
            self.assertEqual(json.loads(command), args)
            self.assertEqual(output, combined)
            run.assert_called_once_with(args, cwd=directory, env={"CGO_ENABLED": "0"},
                                        check=False, timeout=17, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, encoding="utf-8", errors="replace")

    def test_successful_capture_preserves_parseable_stdout_and_quietly_logs(self):
        args = ["go", "env", "-json", "GOHOSTOS", "GOHOSTARCH", "CGO_ENABLED"]
        host = {"GOHOSTOS": "windows", "GOHOSTARCH": "amd64", "CGO_ENABLED": "0"}
        output = json.dumps(host, indent=2) + "\n"
        result = subprocess.CompletedProcess(args, 0, stdout=output)
        console = io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "bootstrap.log"
            with mock.patch.object(verifier.subprocess, "run", return_value=result) as run:
                with contextlib.redirect_stdout(console):
                    returned = verifier.command(args, cwd=directory, env={"GOTOOLCHAIN": "local"},
                                                capture=True, log=log)
            self.assertIs(returned, result)
            self.assertEqual(json.loads(returned.stdout), host)
            self.assertEqual(console.getvalue(), "")
            command, recorded = log.read_text(encoding="utf-8").split("\n", 1)
            self.assertEqual(json.loads(command), args)
            self.assertEqual(recorded, output)
            run.assert_called_once_with(args, cwd=directory, env={"GOTOOLCHAIN": "local"},
                                        check=False, timeout=300, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, encoding="utf-8", errors="replace")


class OwnedTestProcessTest(unittest.TestCase):
    def test_success_waits_for_the_owned_parent_without_terminating_processes(self):
        args = ["go", "tool", "test2json", "client.test.exe", "-test.v=test2json"]
        process = mock.Mock(pid=41234)
        process.wait.return_value = 0
        log = io.StringIO()
        env = {"CGO_ENABLED": "0"}
        with mock.patch.object(verifier.sys, "platform", "win32"):
            with mock.patch.object(verifier.subprocess, "Popen", return_value=process) as start:
                with mock.patch.object(verifier.subprocess, "run") as cleanup:
                    result = verifier.run_test_process(args, cwd="test-project", env=env,
                                                       log=log, timeout=123)
        self.assertEqual(result, 0)
        start.assert_called_once_with(args, cwd="test-project", env=env, stdout=log,
                                      stderr=subprocess.STDOUT)
        process.wait.assert_called_once_with(timeout=123)
        cleanup.assert_not_called()

    def test_timeout_terminates_only_the_owned_tree_and_joins_before_reraising(self):
        args = ["go", "tool", "test2json", "client.test.exe"]
        timeout = subprocess.TimeoutExpired(args, 420)
        process = mock.Mock(pid=41234)
        process.wait.side_effect = [timeout, 1]
        taskkill = ["taskkill.exe", "/PID", "41234", "/T", "/F"]
        env = {"CGO_ENABLED": "0"}
        with mock.patch.object(verifier.sys, "platform", "win32"):
            with mock.patch.object(verifier.subprocess, "Popen", return_value=process):
                with mock.patch.object(verifier.subprocess, "run",
                                       return_value=subprocess.CompletedProcess(taskkill, 0, stdout="terminated\n")) as cleanup:
                    with self.assertRaises(subprocess.TimeoutExpired) as raised:
                        verifier.run_test_process(args, cwd="test-project", env=env,
                                                  log=io.StringIO())
        self.assertIs(raised.exception, timeout)
        cleanup.assert_called_once_with(taskkill, cwd="test-project", env=env, check=False,
                                        timeout=30, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        encoding="utf-8", errors="replace")
        self.assertEqual(process.wait.call_args_list, [mock.call(timeout=420), mock.call(timeout=30)])

    def test_unverified_tree_cleanup_never_reports_the_timeout_as_cleanly_stopped(self):
        args = ["go", "tool", "test2json", "client.test.exe"]
        taskkill = ["taskkill.exe", "/PID", "41234", "/T", "/F"]
        cases = (
            ("tree termination refused", subprocess.CompletedProcess(taskkill, 5, stdout="access denied\n"), 1),
            ("tree termination timed out", subprocess.TimeoutExpired(taskkill, 30), 1),
            ("parent did not join", subprocess.CompletedProcess(taskkill, 0, stdout="terminated\n"),
             subprocess.TimeoutExpired(args, 30)),
        )
        for reason, cleanup_result, joined in cases:
            process = mock.Mock(pid=41234)
            process.wait.side_effect = [subprocess.TimeoutExpired(args, 420), joined]
            with self.subTest(reason=reason), mock.patch.object(verifier.sys, "platform", "win32"):
                with mock.patch.object(verifier.subprocess, "Popen", return_value=process):
                    with mock.patch.object(verifier.subprocess, "run") as cleanup:
                        if isinstance(cleanup_result, Exception):
                            cleanup.side_effect = cleanup_result
                        else:
                            cleanup.return_value = cleanup_result
                        with self.assertRaisesRegex(RuntimeError, "could not confirm termination.*41234"):
                            verifier.run_test_process(args, cwd="test-project", env={}, log=io.StringIO())
            self.assertEqual(process.wait.call_args_list, [mock.call(timeout=420), mock.call(timeout=30)])
            self.assertEqual(cleanup.call_args.args[0], taskkill)


class ForegroundProviderReadinessTest(unittest.TestCase):
    VERSION = "ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable)"

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        self.provider = mock.Mock(spec=subprocess.Popen, pid=41234)
        self.provider.poll.return_value = None

    def ready(self, version=VERSION, proxy="127.0.0.1:40001"):
        (self.output / "daemon-version").write_text(version + "\n", encoding="utf-8")
        (self.output / "proxy").write_text(proxy + "\n", encoding="utf-8")
        (self.output / "provider.ready").touch()

    def test_running_check_rejects_every_terminal_exit_including_zero(self):
        verifier.require_provider_running(self.provider)
        for code in (0, 1, -9):
            self.provider.poll.return_value = code
            with self.subTest(code=code), self.assertRaisesRegex(RuntimeError, "exited unexpectedly"):
                verifier.require_provider_running(self.provider)
        self.provider.wait.assert_not_called()

    def test_ready_requires_exact_version_valid_proxy_and_live_process(self):
        self.ready(proxy=" \t127.0.0.1:40001\r")
        self.assertEqual(verifier.wait_for_provider(self.provider, self.output),
                         (self.VERSION, "127.0.0.1:40001"))
        self.provider.poll.assert_called()
        self.provider.wait.assert_not_called()

    def test_pending_provider_can_publish_readiness_after_the_first_poll(self):
        with mock.patch.object(verifier.time, "monotonic", return_value=10):
            with mock.patch.object(verifier.time, "sleep", side_effect=lambda _: self.ready()) as sleep:
                self.assertEqual(verifier.wait_for_provider(self.provider, self.output, timeout=5),
                                 (self.VERSION, "127.0.0.1:40001"))
        sleep.assert_called_once_with(0.1)
        self.provider.wait.assert_not_called()

    def test_dead_process_is_rejected_before_and_after_ready_publication(self):
        for ready in (False, True):
            if ready:
                self.ready()
            self.provider.poll.return_value = 0
            with self.subTest(ready=ready), self.assertRaisesRegex(RuntimeError, "exited unexpectedly"):
                verifier.wait_for_provider(self.provider, self.output)
        self.provider.wait.assert_not_called()

    def test_error_and_stopped_markers_reject_a_still_pending_live_process(self):
        for name in ("provider.error", "provider.stopped"):
            marker = self.output / name
            marker.touch()
            with self.subTest(marker=name), self.assertRaisesRegex(RuntimeError, "failed before readiness"):
                verifier.wait_for_provider(self.provider, self.output)
            marker.unlink()
        self.provider.wait.assert_not_called()

    def test_pending_readiness_timeout_never_joins_or_kills_the_provider(self):
        with mock.patch.object(verifier.time, "monotonic", side_effect=(10, 15)):
            with mock.patch.object(verifier.time, "sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, "did not become ready"):
                    verifier.wait_for_provider(self.provider, self.output, timeout=5)
        sleep.assert_not_called()
        self.provider.wait.assert_not_called()
        self.provider.kill.assert_not_called()
        self.provider.terminate.assert_not_called()

    def test_ready_rejects_another_release_or_another_commit_of_the_same_release(self):
        versions = (self.VERSION.replace("20.2.4", "20.2.3"),
                    self.VERSION.replace("7f793731f1b39eb4f465e960113d2363c311b964", "0" * 40), "")
        for version in versions:
            self.ready(version=version)
            with self.subTest(version=version), self.assertRaisesRegex(RuntimeError, "fixed Tentacle reference"):
                verifier.wait_for_provider(self.provider, self.output)

    def test_ready_rejects_a_nonloopback_or_out_of_range_proxy(self):
        for proxy in ("192.0.2.1:40001", "127.0.0.1:65536"):
            self.ready(proxy=proxy)
            with self.subTest(proxy=proxy), self.assertRaises(ValueError):
                verifier.wait_for_provider(self.provider, self.output)


class ForegroundProviderCleanupTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        self.provider = mock.Mock(spec=subprocess.Popen, pid=41234)
        self.provider.wait.return_value = 0

    def test_stop_is_published_before_callback_and_join_precedes_final_confirmation(self):
        order = []

        def stop():
            self.assertTrue((self.output / "provider.stop").exists())
            self.assertFalse((self.output / "provider.pid").exists())
            (self.output / "provider.pid").write_text("41234\n", encoding="utf-8")
            order.append("stop")

        def join(timeout):
            self.assertEqual(order, ["stop"])
            self.assertTrue((self.output / "provider.pid").exists())
            self.assertFalse((self.output / "provider.stopped").exists())
            (self.output / "provider.stopped").touch()
            order.append("join")
            return 0

        self.provider.wait.side_effect = join
        self.assertEqual(verifier.finish_provider(self.provider, self.output, stop, timeout=17), 0)
        self.assertEqual(order, ["stop", "join"])
        self.provider.wait.assert_called_once_with(timeout=17)

    def test_pid_published_during_join_cannot_bypass_cleanup_confirmation(self):
        def join(timeout):
            (self.output / "provider.pid").write_text("41234\n", encoding="utf-8")
            return 1

        self.provider.wait.side_effect = join
        with self.assertRaisesRegex(RuntimeError, "without confirming cleanup"):
            verifier.finish_provider(self.provider, self.output, mock.Mock())
        self.provider.wait.assert_called_once_with(timeout=30)
        self.assertTrue((self.output / "provider.pid").exists())

    def test_startup_error_without_pid_is_joined_even_when_stop_callback_fails(self):
        (self.output / "provider.error").write_text("preflight failed\n", encoding="utf-8")
        self.provider.wait.return_value = 2
        stop = mock.Mock(side_effect=RuntimeError("stop command interrupted"))
        self.assertEqual(verifier.finish_provider(self.provider, self.output, stop), 2)
        stop.assert_called_once_with()
        self.provider.wait.assert_called_once_with(timeout=30)
        self.assertTrue((self.output / "provider.stop").exists())
        self.assertFalse((self.output / "provider.pid").exists())

    def test_operation_error_with_confirmed_cleanup_preserves_the_nonzero_exit(self):
        for name in ("provider.pid", "provider.error", "provider.stopped"):
            (self.output / name).touch()
        self.provider.wait.return_value = 1
        self.assertEqual(verifier.finish_provider(self.provider, self.output, mock.Mock()), 1)
        self.provider.wait.assert_called_once_with(timeout=30)

    def test_callback_error_does_not_override_final_confirmed_cleanup(self):
        (self.output / "provider.pid").touch()
        callback_error = RuntimeError("stop command interrupted")

        def join(timeout):
            (self.output / "provider.stopped").touch()
            return 0

        self.provider.wait.side_effect = join
        self.assertEqual(verifier.finish_provider(
            self.provider, self.output, mock.Mock(side_effect=callback_error)), 0)
        self.provider.wait.assert_called_once_with(timeout=30)

    def test_cleanup_error_rejects_stopped_confirmation_with_or_without_a_pid(self):
        (self.output / "provider.stopped").touch()
        (self.output / "provider.cleanup.error").write_text("cleanup failed\n", encoding="utf-8")
        for has_pid in (False, True):
            if has_pid:
                (self.output / "provider.pid").touch()
            with self.subTest(has_pid=has_pid), self.assertRaisesRegex(RuntimeError, "cleanup failed.*ownership retained"):
                verifier.finish_provider(self.provider, self.output, mock.Mock())
        self.assertEqual(self.provider.wait.call_count, 2)

    def test_dead_provider_without_stopped_marker_never_confirms_cleanup(self):
        (self.output / "provider.pid").touch()
        self.provider.poll.return_value = 1
        self.provider.wait.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "without confirming cleanup"):
            verifier.finish_provider(self.provider, self.output, mock.Mock())
        self.provider.wait.assert_called_once_with(timeout=30)

    def test_join_timeout_retains_ownership_without_killing_the_provider(self):
        (self.output / "provider.pid").write_text("41234\n", encoding="utf-8")
        timeout = subprocess.TimeoutExpired("foreground fixture", 17)
        self.provider.wait.side_effect = timeout
        stop = mock.Mock()
        with self.assertRaisesRegex(RuntimeError, "ownership retained") as raised:
            verifier.finish_provider(self.provider, self.output, stop, timeout=17)
        self.assertIs(raised.exception.__cause__, timeout)
        stop.assert_called_once_with()
        self.provider.wait.assert_called_once_with(timeout=17)
        self.provider.kill.assert_not_called()
        self.provider.terminate.assert_not_called()
        self.provider.send_signal.assert_not_called()
        self.assertEqual((self.output / "provider.pid").read_text(encoding="utf-8"), "41234\n")
        self.assertTrue((self.output / "provider.stop").exists())
        self.assertFalse((self.output / "provider.stopped").exists())



class ControllerOutcomeTest(unittest.TestCase):
    """An exit keeps its recorded cause, and an exit before resource
    acquisition is told apart from an unconfirmed cleanup."""

    REFUSAL = "no fixture input reads CEPH_MSGR_TEST_UNREAD_EXAMPLE"

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.output = Path(directory.name)
        self.provider = mock.Mock(spec=subprocess.Popen, pid=41234)

    def refused_before_serve(self):
        # What the controller writes when profile admission refuses it.
        (self.output / "provider.pid").write_text("41234\n", encoding="utf-8")
        (self.output / "provider.error").write_text(self.REFUSAL + "\n", encoding="utf-8")
        (self.output / "provider.unstarted").touch()

    def test_an_exit_before_acquisition_reports_its_recorded_cause(self):
        self.refused_before_serve()
        self.provider.poll.return_value = 1
        with self.assertRaises(RuntimeError) as raised:
            verifier.wait_for_provider(self.provider, self.output)
        message = str(raised.exception)
        self.assertIn("exited unexpectedly with code 1", message)
        self.assertIn("before acquiring fixture resources", message)
        self.assertIn(self.REFUSAL, message)
        self.provider.wait.assert_not_called()

    def test_a_failure_after_acquisition_is_not_called_an_exit_before_it(self):
        for name in ("provider.pid", "provider.stopped"):
            (self.output / name).touch()
        (self.output / "provider.error").write_text("starting the MON failed\n", encoding="utf-8")
        self.provider.poll.return_value = 1
        with self.assertRaises(RuntimeError) as raised:
            verifier.wait_for_provider(self.provider, self.output)
        self.assertIn("the fixture controller failed: starting the MON failed", str(raised.exception))
        self.assertNotIn("before acquiring", str(raised.exception))

    def test_an_exit_before_acquisition_needs_no_cleanup_confirmation(self):
        self.refused_before_serve()
        self.provider.wait.return_value = 1
        self.assertEqual(verifier.finish_provider(self.provider, self.output, mock.Mock()), 1)
        # Nothing is fabricated: the cleanup confirmation stays absent.
        self.assertFalse((self.output / "provider.stopped").exists())

    def test_an_exit_before_acquisition_cannot_mask_a_cleanup_error(self):
        self.refused_before_serve()
        (self.output / "provider.cleanup.error").write_text("cleanup failed\n", encoding="utf-8")
        self.provider.wait.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "cleanup failed.*ownership retained"):
            verifier.finish_provider(self.provider, self.output, mock.Mock())

    def test_an_exit_after_acquisition_without_confirmation_keeps_ownership(self):
        (self.output / "provider.pid").write_text("41234\n", encoding="utf-8")
        (self.output / "provider.error").write_text("lost the controller\n", encoding="utf-8")
        self.provider.wait.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "without confirming cleanup"):
            verifier.finish_provider(self.provider, self.output, mock.Mock())

    def test_a_cleanup_failure_keeps_the_cause_it_followed(self):
        primary = RuntimeError("foreground WSL fixture exited unexpectedly with code 1; " + self.REFUSAL)
        cleanup = RuntimeError("fixture controller exited without confirming cleanup")
        combined = verifier.combined_failure(primary, cleanup)
        self.assertIn(self.REFUSAL, str(combined))
        self.assertIn("without confirming cleanup", str(combined))
        self.assertIs(verifier.combined_failure(None, cleanup), cleanup)

    def test_the_markers_are_kept_with_bounded_texts(self):
        self.refused_before_serve()
        (self.output / "provider.cleanup.error").write_text("x" * (verifier.CAUSE_LIMIT + 10), encoding="utf-8")
        (self.output / "unrelated").write_text("not a marker", encoding="utf-8")
        markers = verifier.controller_markers(self.output)
        self.assertEqual(set(markers), {"provider.pid", "provider.error", "provider.unstarted", "provider.cleanup.error"})
        self.assertEqual(markers["provider.error"], self.REFUSAL)
        self.assertEqual(markers["provider.unstarted"], "")
        self.assertTrue(markers["provider.cleanup.error"].endswith(" [truncated]"))


class WindowsProfilesTest(unittest.TestCase):
    """The Windows fixtures are catalog rows the relay serves, and their tests
    are tests of those rows, so each Linux row is the control of its
    Windows tests."""

    def test_each_profile_is_a_host_ipv4_catalog_row_on_the_pinned_image(self):
        rows = {entry["id"]: entry["params"] for entry in scenario_plan.load_catalog()}
        self.assertEqual([row for row, _ in verifier.PROFILES], [
            "mon-mgr.aes256k.ip4.host", "osd.aes256k.ip4.host",
            "mds-sessions.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-mdssessions"])
        for row, _ in verifier.PROFILES:
            with self.subTest(row=row):
                self.assertIn(row, rows)
                self.assertEqual(rows[row].get("runtime"), "host")
                self.assertEqual(rows[row].get("family"), "4")
                self.assertNotIn("image", rows[row])
        self.assertEqual(verifier.IMAGE, scenario_plan.native_env.IMAGE)
        workflow = (verifier.PROJECT / ".github/workflows/native-scenarios.yml").read_text(encoding="utf-8")
        self.assertIn('image=$(python3 "$RUNNER_TEMP/native_env.py" image)', workflow)
        self.assertIn("IMAGE: ${{ matrix.image || steps.preserve_tools.outputs.image }}", workflow)

    def test_each_test_is_a_test_of_its_row_in_its_suite_package(self):
        rows = {entry["id"]: entry["params"] for entry in scenario_plan.load_catalog()}
        for row, suites in verifier.PROFILES:
            self.assertEqual([suite for suite, _, _ in suites],
                             [suite for suite in verifier.SUITE_PACKAGES if suite in {s for s, _, _ in suites}])
            for suite, tests, minutes in suites:
                directory = verifier.PROJECT / verifier.SUITE_PACKAGES[suite]
                sources = "".join(path.read_text(encoding="utf-8") for path in directory.glob("*_test.go"))
                self.assertGreater(minutes, 0)
                for test in tests:
                    with self.subTest(row=row, test=test):
                        self.assertRegex(sources, r"(?m)^func %s\(t \*testing\.T\) \{" % test)
                        # A row with a selector runs only what it selects; a
                        # suite row runs its whole fixture.
                        if "test_run" in rows[row]:
                            self.assertRegex(test, "^(?:%s)$" % rows[row]["test_run"])

    def test_the_mon_mgr_profile_keeps_the_previous_windows_tests(self):
        self.assertEqual(dict((suite, tests) for suite, tests, _ in verifier.PROFILES[0][1]), {
            "api": ("TestCephContextAdmissionIntegration", "TestCephTellIntegration",
                    "TestCephNamedMonitorTellIntegration", "TestCephReadinessIntegration",
                    "TestCephSnapshotIntegration", "TestCephLogWatchIntegration",
                    "TestCephConfigStreamIntegration", "TestCephDigestIntegration",
                    "TestCephHostnameConfigIntegration",
                    "TestCephMonOSDMapsIntegration", "TestCephMonOSDMapsRecoveryIntegration"),
            "client": ("TestCephIntegration",)})

    def test_the_driver_lists_its_rows(self):
        listed = subprocess.run([sys.executable, str(verifier.PROJECT / "tools/windows_interop.py"), "rows"],
                                check=True, text=True, capture_output=True, timeout=60).stdout
        self.assertEqual(listed.splitlines(), [row for row, _ in verifier.PROFILES])

    def test_the_fixture_profile_must_be_one_the_relay_serves(self):
        manifest = {"image": verifier.IMAGE, "architecture": "amd64", "runtime": "host", "key_type": "aes",
                    "service_cipher": "aes", "connection_mode": "crc", "ip_family": "4", "osd": "1",
                    "osd_store": "bluestore", "osd_replicas": "1", "osd_profile": "legacy-v6", "unrelated": "x"}
        self.assertEqual(verifier.fixture_profile(manifest),
                         {name: value for name, value in manifest.items() if name != "unrelated"})
        for name, value in (("image", "quay.io/ceph/ceph:v20.2.3"), ("runtime", "container"),
                            ("ip_family", "6"), ("osd_store", None)):
            with self.subTest(name=name), self.assertRaises(RuntimeError):
                verifier.fixture_profile(dict(manifest, **{name: value}))


class WindowsTestEnvironmentTest(unittest.TestCase):
    FIXTURE = "/mnt/c/runner/temp/ceph-msgr-windows-abc"
    WINDOWS = "C:\\runner\\temp\\ceph-msgr-windows-abc"

    def test_paths_in_the_fixture_directory_become_windows_paths(self):
        published = {"CEPH_MSGR_CONTROL_DIR": self.FIXTURE, "CEPH_MSGR_KEY_FILE": self.FIXTURE + "/key",
                     "CEPH_MSGR_MDS_FRESH_KEY_FILE": self.FIXTURE + "/mds-fresh.key",
                     "CEPH_MSGR_TEST_PEERS": '{"mon.a":"10.0.0.2:3300"}', "CEPH_MSGR_TEST_OSD": "1",
                     "CEPH_MSGR_TEST_RUN": "", "CEPH_MSGR_TEST_PROXY": "127.0.0.1:40001"}
        self.assertEqual(verifier.windows_test_environment(published, self.FIXTURE, self.WINDOWS), dict(
            published, CEPH_MSGR_CONTROL_DIR=self.WINDOWS, CEPH_MSGR_KEY_FILE=self.WINDOWS + "\\key",
            CEPH_MSGR_MDS_FRESH_KEY_FILE=self.WINDOWS + "\\mds-fresh.key"))

    def test_an_unmappable_or_foreign_entry_is_refused(self):
        for published in ({}, [], {"PATH": "x"}, {"CEPH_MSGR_TEST_OSD": 1},
                          {"CEPH_MSGR_KEYS": "a=" + self.FIXTURE + "/key"},
                          {"CEPH_MSGR_KEY_FILE": self.FIXTURE + "-other/key"}):
            with self.subTest(published=published), self.assertRaises(RuntimeError):
                verifier.windows_test_environment(published, self.FIXTURE, self.WINDOWS)


class OwnedResourcesTest(unittest.TestCase):
    OWNERSHIP = {"container_id": "a" * 64, "network": "ceph-msgr-net",
                 "containers": {"mon.a": "b" * 64, "osd.0": "c" * 64}}

    def test_nothing_owned_remains(self):
        self.assertEqual(verifier.remaining_owned(self.OWNERSHIP, ["d" * 64, ""], ["bridge", "host"]), [])
        self.assertEqual(verifier.remaining_owned({}, ["d" * 64], ["bridge"]), [])

    def test_a_remaining_container_or_network_is_reported(self):
        self.assertEqual(verifier.remaining_owned(self.OWNERSHIP, ["c" * 64, "a" * 12], ["ceph-msgr-net"]),
                         ["container messenger-oracles", "container osd.0", "network ceph-msgr-net"])

    def test_an_owned_container_without_an_id_is_refused(self):
        with self.assertRaises(RuntimeError):
            verifier.remaining_owned({"containers": {"mon.a": ""}}, ["d" * 64], [])


class VerifyFixtureTest(unittest.TestCase):
    """One fixture's steps against mocked WSL processes: what the record
    claims follows what the controller and the engine reported."""
    VERSION = "ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable)"
    PROXY = "127.0.0.1:40001"
    OWNED = "c" * 64
    SUITES = (("api", ("TestCephOSDIOIntegration", "TestCephOSDXattrsIntegration"), 6),)

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.build = self.root / "build"
        self.build.mkdir()
        for name in ("relay", "fixture-controller"):
            (self.build / name).write_text(name, encoding="utf-8")
        self.evidence = self.root / "evidence"
        self.evidence.mkdir()
        (self.root / "temp").mkdir()
        self.calls = []
        self.listed = ""
        self.test_exit = 0
        self.out = None

    def wsl_path(self, path):
        return "/mnt/x" + Path(path).as_posix()

    def execute(self, args, **kwargs):
        self.calls.append(args)
        if "bash" in args:
            action = args[args.index("bash") + 2]
            if action == "stop":
                (self.out / "provider.stopped").touch()
            return subprocess.CompletedProcess(args, 0, stdout="")
        if "ps" in args:
            return subprocess.CompletedProcess(args, 0, stdout=self.listed)
        if "network" in args:
            return subprocess.CompletedProcess(args, 0, stdout="bridge\n")
        self.fail("unexpected command " + str(args))

    def popen(self, args, **kwargs):
        process = mock.Mock(spec=POPEN, pid=4000 + len(self.calls))
        process.poll.return_value = None
        process.wait.return_value = 0
        self.calls.append(args)
        if args[args.index("bash") + 2] == "start":
            self.assertEqual(args[-1], "osd.aes256k.ip4.host")
            self.out = Path(args[args.index("bash") + 3][len("/mnt/x"):])

            def stopped(timeout=None):
                process.poll.return_value = 0
                return 0
            process.wait.side_effect = stopped
        return process

    def ready(self, provider, output, timeout=900):
        out = self.out
        (out / "provider.pid").write_text("123\n", encoding="utf-8")
        (out / "peers.json").write_text(json.dumps({"mon.a": "10.0.0.2:3300"}), encoding="utf-8")
        (out / "fixture-manifest.json").write_text(json.dumps({
            "provider": "github.com/JSYoo5B/ceph-testcontainers-go", "provider_version": "v0.4.0",
            "image": verifier.IMAGE, "architecture": "amd64", "runtime": "host", "key_type": "aes256k",
            "service_cipher": "aes256k", "connection_mode": "secure", "ip_family": "4", "osd": "1",
            "osd_store": "memstore", "osd_replicas": "1", "osd_profile": "legacy-v6"}), encoding="utf-8")
        (out / "fixture-ownership.json").write_text(json.dumps({
            "container_id": "", "network": "ceph-msgr-net", "containers": {"osd.0": self.OWNED}}), encoding="utf-8")
        fixture = self.wsl_path(out)
        (out / verifier.TEST_ENVIRONMENT).write_text(json.dumps({
            "CEPH_MSGR_CONTROL_DIR": fixture, "CEPH_MSGR_KEY_FILE": fixture + "/key",
            "CEPH_MSGR_TEST_PROXY": self.PROXY, "CEPH_MSGR_TEST_OSD": "1"}), encoding="utf-8")
        (out / "provider.ready").touch()
        return self.VERSION, self.PROXY

    def run_tests(self, args, *, cwd, env, log, timeout):
        self.test_env = env
        self.test_args = args
        names = args[-1][len("-test.run=^("):-2].split("|")
        package = args[args.index("-p") + 1]
        for name in names:
            log.write(json.dumps({"Action": "pass", "Package": package, "Test": name}) + "\n")
        log.write(json.dumps({"Action": "pass", "Package": package}) + "\n")
        log.flush()
        return self.test_exit

    def verify(self):
        record = {"row": "osd.aes256k.ip4.host", "cleanup_complete": False}
        with mock.patch.dict(os.environ, {"RUNNER_TEMP": str(self.root / "temp")}), \
                mock.patch.object(verifier.subprocess, "Popen", side_effect=self.popen), \
                mock.patch.object(verifier, "wait_for_holder"), \
                mock.patch.object(verifier, "wait_for_provider", side_effect=self.ready), \
                mock.patch.object(verifier, "check_relay"), \
                mock.patch.object(verifier, "run_test_process", side_effect=self.run_tests), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            try:
                verifier.verify_fixture("osd.aes256k.ip4.host", self.SUITES, record, evidence=self.evidence,
                                        build=self.build, env={"PATH": "x"}, project=self.root,
                                        wsl=["wsl.exe", "--exec"], fixture="/mnt/x/fixture.sh",
                                        execute=self.execute, wsl_path=self.wsl_path)
                return record, None
            except Exception as error:
                return record, error

    def actions(self):
        return [args[args.index("bash") + 2] for args in self.calls if "bash" in args]

    def test_a_passing_fixture_finishes_and_confirms_its_cleanup(self):
        record, error = self.verify()
        self.assertIsNone(error)
        self.assertEqual(self.actions(), ["hold", "start", "finish", "diagnostics", "stop"])
        self.assertEqual(record["suites"], {"api": list(self.SUITES[0][1])})
        self.assertTrue(record["finished"] and record["cleanup_complete"] and record["windows_relay_admission"])
        self.assertEqual(record["owned_remaining"], [])
        self.assertEqual(record["profile"]["osd_store"], "memstore")
        self.assertEqual(self.test_env["CEPH_MSGR_CONTROL_DIR"], str(self.out))
        self.assertEqual(self.test_env["CEPH_MSGR_KEY_FILE"], str(self.out) + "\\key")
        self.assertIn("-test.timeout=6m", self.test_args)
        self.assertFalse(self.out.exists())
        self.assertTrue((self.evidence / "controller-markers.json").exists())

    def test_a_failed_test_is_not_finished_but_its_cleanup_is_confirmed(self):
        self.test_exit = 1
        record, error = self.verify()
        self.assertIn("api native suite failed", str(error))
        self.assertEqual(self.actions(), ["hold", "start", "diagnostics", "stop"])
        self.assertNotIn("finished", record)
        self.assertTrue(record["cleanup_complete"])

    def test_an_owned_container_left_in_the_engine_leaves_cleanup_unconfirmed(self):
        self.listed = "d" * 64 + "\n" + self.OWNED + "\n"
        record, error = self.verify()
        self.assertIn("still lists owned resources after cleanup: container osd.0", str(error))
        self.assertFalse(record["cleanup_complete"])
        failure = json.loads((self.evidence / "cleanup-failure.json").read_text(encoding="utf-8"))
        self.assertIn("container osd.0", failure["error"])
        self.assertTrue(self.out.exists())


class FixtureSequenceTest(unittest.TestCase):
    PROFILES = (("row-1", ()), ("row-2", ()), ("row-3", ()))

    def test_every_fixture_runs_in_order_after_a_confirmed_cleanup(self):
        started = []

        def run_fixture(index, row, suites, record):
            started.append((index, row))
            record["cleanup_complete"] = True

        records = []
        self.assertEqual(verifier.run_profiles(self.PROFILES, run_fixture, records), [])
        self.assertEqual(started, [(1, "row-1"), (2, "row-2"), (3, "row-3")])
        self.assertEqual(records, [{"row": row, "cleanup_complete": True} for row, _ in self.PROFILES])

    def test_a_failure_after_a_confirmed_cleanup_does_not_stop_the_next_fixture(self):
        def run_fixture(index, row, suites, record):
            record["cleanup_complete"] = True
            if row == "row-2":
                raise RuntimeError("api native suite failed")

        records = []
        failures = verifier.run_profiles(self.PROFILES, run_fixture, records)
        self.assertEqual([(row, str(error)) for row, error in failures], [("row-2", "api native suite failed")])
        self.assertEqual([record["row"] for record in records], ["row-1", "row-2", "row-3"])
        self.assertEqual(records[1]["error"], "RuntimeError: api native suite failed")

    def test_no_fixture_starts_after_an_unconfirmed_cleanup(self):
        started = []

        def failing(index, row, suites, record):
            started.append(row)
            raise RuntimeError("fixture controller exited without confirming cleanup")

        records = []
        with self.assertRaisesRegex(RuntimeError, "without confirming cleanup"):
            verifier.run_profiles(self.PROFILES, failing, records)
        self.assertEqual(started, ["row-1"])
        self.assertEqual(records, [{"row": "row-1", "cleanup_complete": False,
                                    "error": "RuntimeError: fixture controller exited without confirming cleanup"}])

        # A fixture that returns without confirming its cleanup is refused
        # the same way before the next start.
        started.clear()

        def unconfirmed(index, row, suites, record):
            started.append(row)

        records = []
        with self.assertRaisesRegex(RuntimeError, "refusing to start the fixture of row-2 after the unconfirmed cleanup of row-1"):
            verifier.run_profiles(self.PROFILES, unconfirmed, records)
        self.assertEqual(started, ["row-1"])


if __name__ == "__main__":
    unittest.main()
