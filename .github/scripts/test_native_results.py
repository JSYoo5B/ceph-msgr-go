import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import tests


class Download(unittest.TestCase):
    def setUp(self):
        self.job, = tests.matrix([("20.2.6", [tests.job(["A", "B"], "mon (secure)", "20.2.6")])])
        self.report = {**self.job, "finished": "2027-01-01T12:00:00Z",
                       "results": {name: {"result": "pass", "seconds": 12} for name in self.job["cases"]}}
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name, "results.json")

    def check(self, passes):
        script = Path(__file__).with_name("native_results.py")
        result = subprocess.run([sys.executable, script, json.dumps(self.job), self.path],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode == 0, passes, result.stderr)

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
