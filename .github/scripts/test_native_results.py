import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile

import native_results
import tests


class Download(unittest.TestCase):
    def setUp(self):
        self.job, = tests.matrix([("20.2.6", [tests.job(["A", "B"], "mon (secure)", "20.2.6")])])
        self.report = {**self.job, "finished": "2027-01-01T12:00:00Z",
                       "results": {name: {"result": "pass", "seconds": 12} for name in self.job["cases"]}}
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name, "results.json")
        self.saved = Path(directory.name, "saved")
        self.saved.mkdir()
        self.archive = self.saved / "artifact"

    def check(self, passes):
        with zipfile.ZipFile(self.archive, "w") as archive:
            archive.writestr("diagnostics/log", "diagnostic contents")
            if self.path.exists():
                archive.write(self.path, "results.json")
        self.check_download(passes)

    def check_download(self, passes):
        script = Path(__file__).with_name("native_results.py")
        digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        result = subprocess.run([sys.executable, script, json.dumps(self.job), self.saved, digest],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode == 0, passes, result.stderr)

    def test_only_one_intact_archive_with_the_upload_digest_passes(self):
        self.path.write_text(json.dumps(self.report))
        self.check(True)
        with self.assertRaisesRegex(ValueError, "digest"):
            native_results.check_archive(self.saved, self.job, "0" * 64)
        original = self.archive.read_bytes()
        self.archive.write_bytes(original.replace(b"diagnostic contents", b"corruption detected"))
        self.check_download(False)
        self.archive.write_bytes(b"invalid")
        self.check_download(False)
        self.archive.write_bytes(original)
        (self.saved / "other").touch()
        self.check_download(False)

    def test_only_a_complete_download_of_the_planned_job_passes(self):
        self.check(False)
        self.path.write_text(json.dumps(self.report))
        self.check(True)
        self.path.write_text("{")
        self.check(False)
        self.path.write_text(json.dumps(self.report).replace('"A": {', '"A": {}, "A": {'))
        self.check(False)
        rows = self.report["results"]
        for change in ({"results": {}}, {"results": {"A": rows["A"]}}, {"results": {**rows, "C": rows["B"]}},
                       {"cases": ["A"], "results": {"A": rows["A"]}}, {"release": "21.2.2"},
                       {"runner": "ubuntu-24.04-arm"}, {"artifact": "another job"}, {"finished": "yesterday"}):
            with self.subTest(change=change):
                self.path.write_text(json.dumps({**self.report, **change}))
                self.check(False)

    def test_each_case_needs_a_pass_and_a_duration(self):
        for row in ({"result": "fail", "seconds": 1}, {"result": "skip", "seconds": 1}, {"result": "pass"},
                    {"result": "pass", "seconds": -1}, {"result": "pass", "seconds": True}):
            with self.subTest(row=row):
                self.report["results"]["B"] = row
                self.path.write_text(json.dumps(self.report))
                self.check(False)
