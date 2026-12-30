"""Controller IPC contract for the development-only POSIX/WSL fixture."""

import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest


PROJECT = Path(__file__).resolve().parent.parent
FIXTURE = PROJECT / "integration/windows-fixture.sh"
SHELL = shutil.which("sh")
VERSION = "ceph version 20.2.6 (93037348b1a1afd7601232d52dd4748e7f9c75f5) tentacle (stable)"
# A case the Windows driver runs (tools/windows_interop.py PROFILES).
CASE = "TestCephOSDIOIntegration suite runtime=host osd=1 osd_native_clients=1 partial=1"

# An independent provider implements the published marker contract. It never
# starts Docker or Ceph; all state belongs to one test's temporary directory.
CONTROLLER = r'''
import json
import os
from pathlib import Path
import sys
import time

args = sys.argv[1:]
out = Path(args[args.index("-output") + 1])
mode = os.environ.get("MOCK_PROVIDER_MODE", "")
(out / "captured.json").write_text(json.dumps({"args": args, "env": {
    key: value for key, value in os.environ.items() if key.startswith("CEPH_MSGR_")}}))
if mode == "admission-refused":
    # The controller's exit before serve acquires anything: its cause and
    # provider.unstarted, never provider.stopped.
    (out / "provider.error").write_text("no fixture input reads CEPH_MSGR_TEST_UNREAD\n")
    (out / "provider.unstarted").touch()
    sys.exit(1)
if mode in ("bootstrap-error", "bootstrap-cleanup-error"):
    (out / "provider.error").write_text("mock bootstrap failed\n")
    if mode == "bootstrap-cleanup-error":
        (out / "provider.cleanup.error").write_text("mock partial bootstrap cleanup failed\n")
    (out / "provider.stopped").touch()
    sys.exit(1)

(out / "daemon-version").write_text(os.environ["MOCK_DAEMON_VERSION"] + "\n")
(out / "proxy").write_text("127.0.0.1:40000\n")
(out / "provider.ready").touch()
count = 0
deadline = time.monotonic() + 20
while time.monotonic() < deadline:
    if (out / "provider.diagnostics").exists():
        count += 1
        (out / "diagnostics-count").write_text(str(count))
        (out / "provider.diagnostics").unlink()
        (out / "provider.diagnostics.done").touch()
    if (out / "provider.finish").exists():
        if mode == "finish-error":
            # A failed finish step ends serve: its cause, its cleanup and
            # provider.stopped, never provider.finished.
            (out / "provider.error").write_text("mock finish failed\n")
            (out / "provider.stopped").touch()
            sys.exit(1)
        (out / "provider.finish").unlink()
        (out / "provider.finished").touch()
    if (out / "provider.stop").exists():
        if mode == "cleanup-error":
            # Cleanup failure has its own marker, independently of operation
            # failure. A stopped marker alone cannot establish clean teardown.
            (out / "provider.cleanup.error").write_text("mock cleanup failed\n")
        (out / "provider.stopped").touch()
        sys.exit(1 if mode == "cleanup-error" else 0)
    time.sleep(0.01)
sys.exit(2)
'''


@unittest.skipUnless(os.name == "posix" and SHELL, "fixture shell executes in POSIX/WSL")
class WindowsFixtureContractTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="ceph-msgr-windows-provider-contract-")
        self.root = Path(self.directory.name)
        self.out = self.root / "out"
        self.out.mkdir()
        self.diag = self.root / "diagnostics"
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.providers = []
        self.env = dict(os.environ, PATH=str(self.bin) + os.pathsep + os.environ["PATH"],
                        MOCK_DAEMON_VERSION=VERSION, MOCK_DOCKER_CALLS=str(self.root / "docker-calls"),
                        CEPH_MSGR_TEST_MODE_REJECTION="mgr", CEPH_MSGR_TEST_CONNECTION_MODE="crc",
                        CEPH_MSGR_MONITORS="192.0.2.10:3300", CEPH_MSGR_IDENTITY="client.unrelated")
        self.env.pop("MOCK_PROVIDER_MODE", None)
        self.write(self.bin / "id", '#!/bin/sh\nprintf "0\\n"\n')
        self.write(self.bin / "docker", '''#!/bin/sh
printf '%s\\n' "$*" >> "$MOCK_DOCKER_CALLS"
case "$1" in
    info) exit 0 ;;
    pull)
        if test -n "${MOCK_PULL_STARTED:-}"; then
            touch "$MOCK_PULL_STARTED"
            while ! test -f "$MOCK_PULL_RELEASE"; do sleep 0.01; done
        fi
        exit 0 ;;
    image) test "$2" = inspect && printf 'amd64\\n' ;;
    *) echo 'Docker lifecycle calls must belong to the controller' >&2; exit 99 ;;
esac
''')
        self.write(self.out / "relay", "#!/bin/sh\nexit 0\n")
        # Use the same Python interpreter as unittest, including paths with
        # spaces. The executable shim is POSIX because the real controller is
        # a Linux binary inside the disposable WSL distribution.
        (self.out / "mock-provider.py").write_text(CONTROLLER, encoding="utf-8")
        self.write(self.out / "fixture-controller", "#!/bin/sh\nexec " + shlex.quote(sys.executable)
                   + " " + shlex.quote(str(self.out / "mock-provider.py")) + ' "$@"\n')

    def write(self, path, text):
        path.write_text(text, encoding="utf-8")
        path.chmod(0o700)

    def action(self, action):
        return subprocess.run([SHELL, str(FIXTURE), action, str(self.out), str(self.diag)],
                              env=self.env, text=True, capture_output=True, timeout=10)

    def launch(self, case=CASE):
        log = (self.root / "provider.log").open("w", encoding="utf-8")
        provider = subprocess.Popen([SHELL, str(FIXTURE), "start", str(self.out), str(self.diag), case],
                                    env=self.env, stdout=log, stderr=subprocess.STDOUT)
        self.providers.append((provider, log))
        return provider

    def wait_for(self, predicate):
        deadline = time.monotonic() + 5
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail("mock fixture did not reach its expected state")
            time.sleep(0.01)

    def start_provider(self):
        provider = self.launch()
        self.wait_for(lambda: (self.out / "provider.ready").exists() or provider.poll() is not None)
        self.assertIsNone(provider.poll(), (self.root / "provider.log").read_text())
        self.assertTrue((self.out / "provider.ready").exists())
        self.assertEqual((self.out / "provider.pid").read_text().strip(), str(provider.pid))
        return provider

    def tearDown(self):
        try:
            (self.out / "provider.stop").touch()
            (self.root / "pull-release").touch()
            for provider, log in self.providers:
                try:
                    provider.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    # Only this test's mock process is terminated on assertion
                    # failure. The real driver never kills its controller.
                    provider.kill()
                    provider.wait(timeout=5)
                finally:
                    log.close()
        finally:
            self.directory.cleanup()

    def test_lifecycle_preserves_native_profile_and_supports_repeated_diagnostics(self):
        provider = self.start_provider()
        captured = json.loads((self.out / "captured.json").read_text())
        self.assertEqual(captured["args"], ["serve", "-project", str(PROJECT), "-output", str(self.out),
                                            "-diagnostics", str(self.diag)])
        # Exactly the environment of the case; nothing inherited survives.
        self.assertEqual(captured["env"], case_environment(CASE))
        self.assertEqual(captured["env"]["CEPH_MSGR_TEST_OSD"], "1")
        self.assertEqual(captured["env"]["CEPH_MSGR_TEST_CEPH"], VERSION.split()[2])
        for count in (1, 2):
            diagnostics = self.action("diagnostics")
            self.assertEqual(diagnostics.returncode, 0, diagnostics.stderr)
            self.assertEqual((self.out / "diagnostics-count").read_text(), str(count))
            self.assertIsNone(provider.poll())
        stopped = self.action("stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertTrue((self.out / "provider.stopped").exists())
        self.assertEqual(provider.wait(timeout=5), 0)
        calls = (self.root / "docker-calls").read_text().splitlines()
        self.assertFalse(any(line.split()[0] in ("run", "rm", "cp", "logs", "exec", "port") for line in calls))

    def test_stop_during_preflight_prevents_a_late_controller_launch(self):
        self.env["MOCK_PULL_STARTED"] = str(self.root / "pull-started")
        self.env["MOCK_PULL_RELEASE"] = str(self.root / "pull-release")
        provider = self.launch()
        self.wait_for(lambda: (self.root / "pull-started").exists())
        self.assertFalse((self.out / "provider.pid").exists())
        stopped = self.action("stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertTrue((self.out / "provider.stop").exists())
        self.assertIsNone(provider.poll())
        (self.root / "pull-release").touch()
        self.assertEqual(provider.wait(timeout=5), 0)
        self.assertFalse((self.out / "provider.pid").exists())
        self.assertFalse((self.out / "captured.json").exists())

    def test_unexpected_foreground_exit_does_not_confirm_cleanup(self):
        provider = self.start_provider()
        # Simulate an external WSL process death, rather than a stop request.
        provider.terminate()
        provider.wait(timeout=5)
        stopped = self.action("stop")
        self.assertNotEqual(stopped.returncode, 0)
        self.assertIn("without confirming cleanup", stopped.stderr)
        self.assertFalse((self.out / "provider.stopped").exists())

    def test_preflight_failure_has_no_controller_ownership(self):
        (self.out / "relay").unlink()
        provider = self.launch()
        self.assertNotEqual(provider.wait(timeout=5), 0)
        self.assertFalse((self.out / "provider.pid").exists())
        self.assertEqual(self.action("stop").returncode, 0)
        self.assertFalse((self.root / "docker-calls").exists())

    def test_refusal_before_serve_needs_no_cleanup_and_fabricates_no_confirmation(self):
        self.env["MOCK_PROVIDER_MODE"] = "admission-refused"
        provider = self.launch()
        self.assertNotEqual(provider.wait(timeout=5), 0)
        self.assertTrue((self.out / "provider.pid").exists())
        diagnostics = self.action("diagnostics")
        self.assertNotEqual(diagnostics.returncode, 0)
        self.assertIn("before acquiring fixture resources", diagnostics.stderr)
        stopped = self.action("stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertIn("before acquiring fixture resources", stopped.stderr)
        self.assertNotIn("without confirming cleanup", stopped.stderr)
        self.assertFalse((self.out / "provider.stopped").exists())
        self.assertIn("no fixture input reads", (self.out / "provider.error").read_text())

    def test_unstarted_marker_cannot_mask_a_cleanup_error(self):
        finished = subprocess.Popen([SHELL, "-c", "exit 0"])
        finished.wait(timeout=5)
        (self.out / "provider.pid").write_text(str(finished.pid))
        (self.out / "provider.unstarted").touch()
        (self.out / "provider.cleanup.error").write_text("mock cleanup failed\n")
        stopped = self.action("stop")
        self.assertNotEqual(stopped.returncode, 0)
        self.assertIn("cleanup failed", stopped.stderr)

    def test_partial_bootstrap_error_does_not_mislabel_successful_cleanup(self):
        self.env["MOCK_PROVIDER_MODE"] = "bootstrap-error"
        provider = self.launch()
        self.assertNotEqual(provider.wait(timeout=5), 0)
        stopped = self.action("stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertTrue((self.out / "provider.error").exists())
        self.assertFalse((self.out / "provider.cleanup.error").exists())

    def test_cleanup_error_is_reported_even_with_stopped_marker(self):
        self.env["MOCK_PROVIDER_MODE"] = "cleanup-error"
        provider = self.start_provider()
        stopped = self.action("stop")
        self.assertNotEqual(stopped.returncode, 0)
        self.assertIn("cleanup failed", stopped.stderr)
        self.assertTrue((self.out / "provider.stopped").exists())
        self.assertTrue((self.out / "provider.cleanup.error").exists())
        self.assertEqual(provider.wait(timeout=5), 1)

    def test_partial_bootstrap_cleanup_failure_is_preserved(self):
        self.env["MOCK_PROVIDER_MODE"] = "bootstrap-cleanup-error"
        provider = self.launch()
        self.assertNotEqual(provider.wait(timeout=5), 0)
        stopped = self.action("stop")
        self.assertNotEqual(stopped.returncode, 0)
        self.assertIn("cleanup failed", stopped.stderr)
        self.assertTrue((self.out / "provider.error").exists())
        self.assertTrue((self.out / "provider.cleanup.error").exists())
        self.assertTrue((self.out / "provider.stopped").exists())

    def test_no_launch_cleanup_is_allowed_despite_operation_error(self):
        (self.out / "provider.error").write_text("mock validation failure\n")
        self.assertEqual(self.action("stop").returncode, 0)
        self.assertNotEqual(self.action("diagnostics").returncode, 0)
        self.assertFalse((self.root / "docker-calls").exists())

    def test_dead_provider_cannot_claim_cleanup_without_confirmation(self):
        finished = subprocess.Popen([SHELL, "-c", "exit 0"])
        finished.wait(timeout=5)
        (self.out / "provider.pid").write_text(str(finished.pid))
        stopped = self.action("stop")
        self.assertNotEqual(stopped.returncode, 0)
        self.assertIn("without confirming cleanup", stopped.stderr)
        self.assertFalse((self.out / "provider.stopped").exists())

    def test_old_diagnostics_ack_cannot_mask_a_stopped_provider(self):
        (self.out / "provider.pid").write_text(str(os.getpid()))
        (self.out / "provider.stopped").touch()
        (self.out / "provider.diagnostics.done").touch()
        diagnostics = self.action("diagnostics")
        self.assertNotEqual(diagnostics.returncode, 0)
        self.assertIn("stopped before collecting diagnostics", diagnostics.stderr)
        self.assertFalse((self.out / "provider.diagnostics.done").exists())


    def test_finish_waits_for_the_controller_to_finish(self):
        provider = self.start_provider()
        finished = self.action("finish")
        self.assertEqual(finished.returncode, 0, finished.stderr)
        self.assertTrue((self.out / "provider.finished").exists())
        self.assertFalse((self.out / "provider.finish").exists())
        self.assertIsNone(provider.poll())
        self.assertEqual(self.action("stop").returncode, 0)
        self.assertEqual(provider.wait(timeout=5), 0)

    def test_a_failed_finish_is_not_reported_as_finished(self):
        self.env["MOCK_PROVIDER_MODE"] = "finish-error"
        provider = self.start_provider()
        finished = self.action("finish")
        self.assertNotEqual(finished.returncode, 0)
        self.assertIn("before finishing", finished.stderr)
        self.assertFalse((self.out / "provider.finished").exists())
        self.assertEqual(provider.wait(timeout=5), 1)
        # Its cleanup is still confirmed separately.
        self.assertEqual(self.action("stop").returncode, 0)

    def test_finish_needs_a_launched_controller(self):
        finished = self.action("finish")
        self.assertNotEqual(finished.returncode, 0)
        self.assertIn("was not launched", finished.stderr)

    def test_a_case_outside_the_relay_starts_no_controller(self):
        for case, reason in (("TestCephOSDIOIntegration suite osd=1 osd_store=bluestore osd_native_clients=1 partial=1", "does not use the host runtime"),
                            ("TestCephIdleSessionsIntegration suite ip_family=6 runtime=host idle_sessions=1", "is not IPv4"),
                            ("TestCephNoSuchIntegration", "no case TestCephNoSuchIntegration")):
            with self.subTest(case=case):
                provider = self.launch(case)
                self.assertEqual(provider.wait(timeout=10), 2)
                self.assertIn(reason, (self.root / "provider.log").read_text())
                self.assertFalse((self.out / "provider.pid").exists())
                self.assertFalse((self.root / "docker-calls").exists())

    def test_start_requires_a_case(self):
        started = subprocess.run([SHELL, str(FIXTURE), "start", str(self.out), str(self.diag)],
                                 env=self.env, text=True, capture_output=True, timeout=10)
        self.assertEqual(started.returncode, 2)
        self.assertIn("usage:", started.stderr)
        self.assertFalse((self.out / "provider.pid").exists())


def case_environment(case):
    """The environment of the case as tests.py env prints it."""
    printed = subprocess.run([sys.executable, str(PROJECT / ".github/scripts/tests.py"), "env", case],
                             check=True, text=True, capture_output=True, timeout=60).stdout
    environment = {}
    for line in printed.splitlines():
        name, value = line.removeprefix("export ").split("=", 1)
        environment[name] = shlex.split(value)[0] if value != "''" else ""
    return environment


if __name__ == "__main__":
    unittest.main()
