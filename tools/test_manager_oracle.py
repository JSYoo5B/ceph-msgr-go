import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ORACLE = Path(__file__).with_name("manager_oracle.py")
# Stands in for librados: answers every command with the dump beside it.
RADOS = '''
import pathlib
class Rados:
    def __init__(self, **options): pass
    def __enter__(self): return self
    def __exit__(self, *error): pass
    def mon_command(self, command, data):
        return 0, pathlib.Path(__file__).with_name("dump.json").read_bytes(), ""
'''
DUMP = {"epoch": 7, "available": True, "active_name": "a", "active_gid": 4100, "standbys": [], "modules": ["iostat"],
        "services": {}, "always_on_modules": {"reef": ["balancer"]}, "available_modules": []}


class ManagerOracleTest(unittest.TestCase):
    def run_oracle(self, policy, family="reef"):
        """The recorded metadata of a dump that ends with this policy, as JSON text."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "rados.py").write_text(RADOS, encoding="utf-8")
            (root / "dump.json").write_text(json.dumps(DUMP)[:-1] + policy + "}", encoding="utf-8")
            (root / "ceph-release.json").write_text(json.dumps({"family": family}), encoding="utf-8")
            done = subprocess.run([sys.executable, str(ORACLE), str(root), str(root)], capture_output=True, text=True,
                                  env={**os.environ, "PYTHONPATH": str(root)})
            self.assertEqual(done.returncode, 0, done.stderr)
            return json.loads((root / "manager-oracle.json").read_text(encoding="utf-8"))

    def test_records_the_field_and_not_the_release(self):
        for family in ("reef", "squid"):
            for policy, want in (("", None), (', "force_disabled_modules": {}', []),
                                 (', "force_disabled_modules": {"module": "progress", "module": "status"}',
                                  ["progress", "status"])):
                with self.subTest(family=family, policy=policy):
                    self.assertEqual(self.run_oracle(policy, family)["force_disabled_modules"], want)


if __name__ == "__main__":
    unittest.main()
