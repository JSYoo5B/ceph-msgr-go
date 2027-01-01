"""Exercise the installer without needing a network, a Linux runner or a release."""
import hashlib
import io
import json
from pathlib import Path
import re
import ssl
import tarfile
import tempfile
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

import golangci_lint_install as lint


ROOT = Path(__file__).resolve().parents[2]
ACTION = "./.github/actions/golangci-lint"


def release(version):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w:gz") as tar:
        content = b"synthetic binary"
        entry = tarfile.TarInfo(f"golangci-lint-{version}-linux-amd64/golangci-lint")
        entry.size = len(content)
        tar.addfile(entry, io.BytesIO(content))
    data.headers = {"Content-Length": str(data.tell())}
    data.seek(0)
    return data


def status(code):
    return HTTPError("https://example.invalid", code, "failure", {}, None)


class InstallerTest(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.temp = Path(workspace.name)
        self.archive = self.temp / "golangci-lint.tar.gz"
        self.data = release("2.3.4")
        self.pin = {"version": "2.3.4", "sha256": hashlib.sha256(self.data.getvalue()).hexdigest()}

    @patch.object(lint.time, "sleep")
    @patch.object(lint.subprocess, "check_output", return_value="golangci-lint has version 2.3.4 built with Go")
    @patch.object(lint, "urlopen")
    def test_retry_download_and_restore(self, fetch, execute, sleep):
        fetch.side_effect = [ConnectionResetError(), status(429), status(504), self.data]
        for _ in range(2):
            directory = lint.install(self.temp, self.pin)
            self.assertEqual((directory / "golangci-lint").read_bytes(), b"synthetic binary")
        self.assertEqual((fetch.call_count, execute.call_count, sleep.call_count), (4, 2, 3))
        self.archive.write_bytes(b"corrupted cache")
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            lint.install(self.temp, self.pin)
        self.assertEqual((fetch.call_count, execute.call_count), (4, 2))

    @patch.object(lint.time, "sleep")
    @patch.object(lint, "urlopen")
    def test_permanent_and_exhausted_failures(self, fetch, sleep):
        for error in (status(404), status(403), URLError(ssl.SSLCertVerificationError())):
            fetch.reset_mock()
            fetch.side_effect = error
            with self.assertRaises(URLError):
                lint.install(self.temp, self.pin)
            self.assertEqual(fetch.call_count, 1)
        fetch.reset_mock()
        fetch.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            lint.install(self.temp, self.pin)
        self.assertEqual((fetch.call_count, sleep.call_count), (4, 3))

    @patch.object(lint.subprocess, "check_output", return_value="golangci-lint has version 2.3.40")
    @patch.object(lint, "urlopen")
    def test_reject_corruption_before_execution_and_check_exact_version(self, fetch, execute):
        fetch.return_value = self.data
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            lint.install(self.temp, dict(self.pin, sha256="0" * 64))
        execute.assert_not_called()
        with self.assertRaisesRegex(ValueError, "version mismatch"):
            lint.install(self.temp, self.pin)

    def test_archive_restore_is_unconditional_and_save_tracks_the_default_branch(self):
        action = (ROOT / ACTION / "action.yml").read_text()
        restore, save = action.split("    - name: Save a verified download from the default branch\n")
        self.assertIn("uses: actions/cache/restore@", restore)
        self.assertNotIn("if:", restore)
        self.assertTrue(save.startswith(
            "      if: steps.archive.outputs.cache-hit != 'true' && "
            "github.ref == format('refs/heads/{0}', github.event.repository.default_branch) && "
            "(github.event_name == 'schedule' || "
            "github.event_name == 'workflow_dispatch')\n"
            "      uses: actions/cache/save@"))

    def test_only_the_shared_installer_supplies_the_linter(self):
        pin = json.loads(lint.PIN.read_text())["golangci-lint"]
        self.assertRegex(pin["version"], r"^\d+\.\d+\.\d+$")
        self.assertRegex(pin["sha256"], "^[0-9a-f]{64}$")
        action = (ROOT / ACTION / "action.yml").read_text()
        self.assertIn("hashFiles('" + lint.PIN.relative_to(ROOT).as_posix() + "')", action)
        self.assertIn("run: python3 .github/scripts/golangci_lint_install.py", action)
        self.assertNotRegex(action, r"(?m)^inputs:")
        self.assertIn("default: standard", (ROOT / ".golangci.yml").read_text())
        for path in (ROOT / ".github/workflows").glob("*.y*ml"):
            workflow = path.read_text()
            self.assertNotIn("golangci/golangci-lint-action", workflow)
            self.assertNotRegex(workflow, r"golangci-lint(?:@|/releases/| install)")
            expected = {"periodic.yml": ("cache",), "code.yml": ("unit", "lint"), "structural-collect.yml": ("collect",)}
            for job in expected.get(path.name, ()):
                body = workflow.split(f"\n  {job}:\n", 1)[1]
                body = re.split(r"(?m)^  [\w-]+:", body, maxsplit=1)[0]
                self.assertEqual(body.count("uses: " + ACTION + "\n"), 1, job)
                self.assertNotRegex(body, re.escape(ACTION) + r"\s+with:")


if __name__ == "__main__":
    unittest.main()
