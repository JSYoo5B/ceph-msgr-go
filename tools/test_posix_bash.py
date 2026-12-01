"""The shell-execution tests' Bash is explicit and probed, never the WSL launcher."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import posix_bash


class Canned(posix_bash.Bash):
    """A Bash whose probe returns canned output instead of running."""

    def __init__(self, code, stdout, stderr=""):
        super().__init__("canned-bash", "")
        self.result = subprocess.CompletedProcess([], code, stdout, stderr)

    def run(self, script, variables, flags=("-eo", "pipefail")):
        return self.result


class PosixBashTests(unittest.TestCase):
    def test_this_platform_resolves_a_bash_that_runs_a_block(self):
        bash = posix_bash.resolve()
        result = bash.run('[[ "$X" =~ ^[0-9]+$ ]] && printf %s "$((X + 1))-$(date +%s)"', {"X": "41"})
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertRegex(result.stdout, r"^42-[0-9]+$")
        self.assertNotIn("JOB_STARTED", bash.env())

    def test_the_probe_rejects_the_launcher_wsl_and_a_missing_date(self):
        launcher = "Windows Subsystem for Linux has no installed distributions.\n"
        for os_name, bash, accepted in (
                ("nt", Canned(1, launcher), False),
                ("nt", Canned(0, "5 Linux 1764576000\n"), False),
                ("nt", Canned(0, "5 MINGW64_NT-10.0-26100 \n", "date: command not found"), False),
                ("nt", Canned(0, "5 MINGW64_NT-10.0-26100 1764576000\n"), True),
                ("nt", Canned(0, "5 MSYS_NT-10.0-26100 1764576000\n"), True),
                ("posix", Canned(0, "5 Linux 1764576000\n"), True),
                ("posix", Canned(0, "3 Darwin 1764576000\n"), True),
                ("posix", Canned(127, ""), False)):
            with self.subTest(os=os_name, stdout=bash.result.stdout):
                reason = posix_bash.probe(bash, windows=os_name == "nt")
                self.assertEqual(reason is None, accepted, reason)

    def test_windows_candidates_skip_the_system_directory_and_prefer_msys_usr_bin(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            system32 = root / "Windows" / "System32"
            apps = root / "Users" / "u" / "AppData" / "Local" / "Microsoft" / "WindowsApps"
            git = root / "Program Files" / "Git"
            for path in (system32 / "bash.exe", apps / "bash.exe", git / "bin" / "bash.exe",
                         git / "usr" / "bin" / "bash.exe"):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"")
            env = {"SYSTEMROOT": str(root / "Windows"), "ProgramFiles": str(root / "Program Files"),
                   "PATH": os.pathsep.join((str(system32), str(apps), str(git / "bin")))}
            with mock.patch.dict(posix_bash.os.environ, env, clear=True), \
                    mock.patch.object(posix_bash.shutil, "which", return_value=None):
                found = posix_bash.windows_candidates()
            self.assertEqual(found, [(git / "usr" / "bin" / "bash.exe").resolve()])
            # Only the launcher: nothing to try, and resolution says so
            # instead of falling back to a bare "bash".
            env["PATH"] = str(system32)
            env.pop("ProgramFiles")
            with mock.patch.dict(posix_bash.os.environ, env, clear=True), \
                    mock.patch.object(posix_bash.shutil, "which", return_value=None):
                self.assertEqual(posix_bash.windows_candidates(), [])
                with self.assertRaisesRegex(AssertionError, "no candidate found"):
                    posix_bash.resolve(windows=True)


if __name__ == "__main__":
    unittest.main()
