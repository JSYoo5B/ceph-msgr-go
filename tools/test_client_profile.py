import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import client_profile


class ProfileRun(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "results"
        self.enterContext(patch.object(sys, "argv", ["client_profile", str(self.root), "--profiles"]))
        self.enterContext(patch.object(subprocess, "check_output", side_effect=[
            '{"GOOS":"darwin","GOARCH":"arm64"}', "Test CPU", "revision", ""]))
        self.run_process = self.enterContext(patch.object(subprocess, "run"))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def test_each_mode_has_separate_settings_and_trace(self):
        def run(args, *, check, env, cwd=None, **kwargs):
            self.assertTrue(check)
            if cwd is None:
                return
            self.assertIn("-test.cpuprofile=cpu.pprof", args)
            self.assertEqual(env["CEPH_MSGR_LOAD_DIR"], str(cwd))
            self.assertEqual(env["CEPH_MSGR_LOAD_TRANSPORT"], cwd.name.split("-")[0])
            (cwd / "trace.json").write_text('{"cleanup":true}')

        self.run_process.side_effect = run
        client_profile.main()
        for mode in ("secure", "crc"):
            for label, settings in (("default", {}), ("gc50", {"GOGC": "50"}), ("limit", {"GOMEMLIMIT": "12MiB"})):
                target = self.root / (mode + "-" + label)
                self.assertTrue((target / "trace.json").is_file())
                self.assertEqual(json.loads((target / "environment.json").read_text())["settings"], settings)

    def test_refuses_reuse(self):
        self.root.mkdir()
        with self.assertRaises(FileExistsError):
            client_profile.main()
        self.run_process.assert_not_called()

    def test_failed_build(self):
        self.run_process.side_effect = subprocess.CalledProcessError(1, "go")
        with self.assertRaises(subprocess.CalledProcessError):
            client_profile.main()
        self.assertFalse(list(self.root.iterdir()))

    def test_missing_trace(self):
        with self.assertRaises(FileNotFoundError):
            client_profile.main()
        self.assertFalse((self.root / "secure-gc50").exists())


if __name__ == "__main__":
    unittest.main()
