import json
from pathlib import Path
import shutil
import tempfile
import unittest

import diagnostics_probe as probe
import native_env
import native_terminal

ROOT = Path(__file__).resolve().parents[1]
IMAGE_ID = "sha256:" + "a" * 64


class ProbeTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.diagnostics = self.root / "ceph-diagnostics"
        self.diagnostics.mkdir()
        (self.root / "cleanup-inventory.json").write_text('{"verdict":"verified"}')
        for name in ("crash-metadata.json", "provider-diagnostics.json"):
            (self.diagnostics / name).write_text('{"containers":[{}]}')
        self.manifest = self.diagnostics / "fixture-manifest.json"
        self.manifest.write_text(json.dumps(dict(image=native_env.IMAGE, image_id=IMAGE_ID, architecture="amd64")))
        binary = self.root / "probe.test"
        binary.write_text("test binary")
        self.source = ROOT / "tools/testdata/diagnostics_probe.go.txt"
        (self.root / "ceph-tests.log").write_text(
            "Running Ceph test suite: api\ncontrolled failure after MON reply binary=%s source=%s\n"
            "--- FAIL: TestCephDiagnosticsProbe (0.1s)\n" % (probe.digest(binary), probe.digest(self.source)))

    def audit(self, mode):
        probe.audit(self.root, mode, native_env.IMAGE, IMAGE_ID)

    def download(self):
        self.audit("write")
        target = self.root / "download"
        target.mkdir()
        shutil.copyfile(self.root / "ceph-tests.log", target / "ceph-tests.log")
        shutil.copytree(self.diagnostics, target / "ceph-diagnostics")
        return target

    def test_unexpected_download_entries(self):
        target = self.download()
        for name in ("extra.json", "other/report.json", "ceph-diagnostics/extra.json"):
            with self.subTest(name=name):
                extra = target / name
                extra.parent.mkdir(exist_ok=True)
                extra.write_text("{}")
                with self.assertRaisesRegex(ValueError, "entry list"):
                    self.audit("download")
                extra.unlink()

    def test_original_and_download(self):
        target = self.download()
        self.audit("download")
        (target / "ceph-diagnostics/provider-diagnostics.json").write_text('{"containers":[{"changed":true}]}')
        with self.assertRaisesRegex(ValueError, "content differs"):
            self.audit("download")

    def test_missing_at_write_or_wrong_identity(self):
        self.manifest.unlink()
        with self.assertRaises(FileNotFoundError):
            self.audit("write")
        self.manifest.write_text(json.dumps(dict(image=native_env.IMAGE, image_id="other")))
        with self.assertRaisesRegex(ValueError, "image mismatch"):
            self.audit("write")
        (self.root / "probe.test").write_text("other")
        with self.assertRaisesRegex(ValueError, "binary or source"):
            self.audit("write")

    def test_leak_refuses_the_proof(self):
        (self.root / "cleanup-inventory.json").write_text('{"verdict":"leaked"}')
        with self.assertRaisesRegex(ValueError, "cleanup"):
            self.audit("write")

    def test_only_the_controlled_failure_is_expected(self):
        (self.root / "expected-tests.json").write_text(json.dumps({
            "selector": "^TestCephDiagnosticsProbe$", "expected": [["api", "TestCephDiagnosticsProbe"]]}))
        result = native_terminal.record(dict(
            TESTED_SHA="a" * 40, CONTROLLER_SHA="a" * 40, RUN_ID="2", RUN_ATTEMPT="1",
            SCENARIO="diagnostics-probe", RESULT="success", TEST_OUTCOME="failure", IMAGE=native_env.IMAGE,
            RUNNER_ARCH="X64", PULLED_IMAGE_ARCH="amd64"), self.root)
        self.assertFalse(result["accepted"])
        probe.verdict(self.root)
        result["test_result"] = "passed"
        (self.root / "scenario-result/result.json").write_text(json.dumps(result))
        with self.assertRaisesRegex(ValueError, "deliberately failed"):
            probe.verdict(self.root)

    def test_only_the_manual_workflow_stages_the_probe(self):
        workflows = ROOT / ".github/workflows"
        callers = [path.name for path in workflows.glob("*.yml") if "diagnostics_probe: true" in path.read_text()]
        self.assertEqual(callers, ["diagnostics-proof.yml"])
        self.assertFalse((ROOT / "integration/diagnostics_probe_test.go").exists())
        workflow = (workflows / "native-scenarios.yml").read_text()
        order = [workflow.index(name) for name in ("diagnostics_probe.py write", "Preserve failed Ceph",
                 "Download the exact failed job archive", "diagnostics_probe.py download", "diagnostics_probe.py verdict")]
        self.assertEqual(order, sorted(order))
