"""Tests of the native OSD client builder (tools/osd_native_clients.py) and
of the native workflow steps that stage its clients."""
import hashlib
import json
from pathlib import Path
import re
import tempfile
import types
import unittest
from unittest import mock

import build_sparse_read_oracle
import native_test_results
import osd_native_clients as clients

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "native-scenarios.yml"


def job(text, name):
    start = text.index("\n  %s:\n" % name)
    end = re.search(r"(?m)^  [a-z_]+:\n", text[start + 2:])
    return text[start:start + 2 + end.start()] if end else text[start:]


def step(text, name):
    start = text.index("      - name: %s\n" % name)
    end = text.find("\n      - ", start + 1)
    return text[start:] if end < 0 else text[start:end]


class ClientTreeTest(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.root = Path(self.scratch.name)
        (self.root / "tools").mkdir()
        for name in {wrapper for _, wrapper, _ in clients.CLIENTS} | set(clients.BUILD_SCRIPTS):
            (self.root / "tools" / name).write_text("// %s\n" % name)
        self.clients = self.root / "clients"
        self.clients.mkdir()
        for name, wrapper, _ in clients.CLIENTS:
            self.write(name, wrapper)

    def tearDown(self):
        self.scratch.cleanup()

    def write(self, name, wrapper, binary=None, **proof):
        binary = b"\x7fELF" + name.encode() * 16 if binary is None else binary
        (self.clients / name).write_bytes(binary)
        record = {"source_commit": build_sparse_read_oracle.COMMIT, "image": build_sparse_read_oracle.IMAGE,
                  "binary_sha256": hashlib.sha256(binary).hexdigest(),
                  "wrapper_sha256": hashlib.sha256((self.root / "tools" / wrapper).read_bytes()).hexdigest()}
        record.update(proof)
        (self.clients / (name + ".proof.json")).write_text(json.dumps(record))

    def test_verify_accepts_clients_of_this_tree_only(self):
        checked = clients.verify(self.root, self.clients)
        self.assertEqual(sorted(checked), sorted(name for name, _, _ in clients.CLIENTS))
        name, wrapper, _ = clients.CLIENTS[0]
        cases = {
            "not a bounded ELF binary": dict(binary=b"#!/bin/sh\n" * 10),
            "binary_sha256": dict(binary_sha256="0" * 64),
            "source_commit": dict(source_commit="0" * 40),
            "image": dict(image="quay.io/ceph/ceph:v20.2.3"),
            "wrapper_sha256": dict(wrapper_sha256="1" * 64),
        }
        for reason, change in cases.items():
            with self.subTest(reason=reason):
                self.write(name, wrapper, **change)
                with self.assertRaisesRegex(clients.ClientError, reason):
                    clients.verify(self.root, self.clients)
                self.write(name, wrapper)
        # A changed wrapper invalidates the client built from the old one.
        (self.root / "tools" / wrapper).write_text("// changed\n")
        with self.assertRaisesRegex(clients.ClientError, "wrapper_sha256"):
            clients.verify(self.root, self.clients)

    def test_verify_keeps_the_fixture_bounds(self):
        name, wrapper, _ = clients.CLIENTS[1]
        self.write(name, wrapper, binary=b"\x7fELF" + b"\0" * clients.BINARY_LIMIT)
        with self.assertRaisesRegex(clients.ClientError, "exceeds"):
            clients.verify(self.root, self.clients)
        self.write(name, wrapper, padding="x" * clients.PROOF_LIMIT)
        with self.assertRaisesRegex(clients.ClientError, "exceeds"):
            clients.verify(self.root, self.clients)
        (self.clients / (name + ".proof.json")).unlink()
        with self.assertRaisesRegex(clients.ClientError, name):
            clients.verify(self.root, self.clients)

    def test_the_key_names_the_runner_and_every_input(self):
        key = clients.cache_key(self.root, "Linux", "X64")
        self.assertRegex(key, r"^osd-native-clients-v1-Linux-X64-[0-9a-f]{32}$")
        self.assertNotEqual(key, clients.cache_key(self.root, "Linux", "ARM64"))
        for name in sorted({wrapper for _, wrapper, _ in clients.CLIENTS} | set(clients.BUILD_SCRIPTS)):
            with self.subTest(name=name):
                original = (self.root / "tools" / name).read_text()
                (self.root / "tools" / name).write_text(original + "// changed\n")
                self.assertNotEqual(clients.cache_key(self.root, "Linux", "X64"), key)
                (self.root / "tools" / name).write_text(original)
        self.assertEqual(clients.cache_key(self.root, "Linux", "X64"), key)


class PreparationTest(unittest.TestCase):
    def encoder(self, labels):
        """A stand-in of osd_alloc_hint_native_encoder whose build runs labels."""
        module = types.ModuleType("osd_alloc_hint_native_encoder")
        ran = []
        module.command = lambda argv, cwd, label, env=None: ran.append(label) or ""

        def build(root, wrapper, build_target="", output_name="", status=None):
            module.target = build_target
            for label in labels:
                module.command([], root, label)
        module.build = build
        return module, ran

    def test_the_preparation_stops_after_the_cmake_configuration(self):
        module, ran = self.encoder(["development-packages", clients.CONFIGURED, "native-encoder-compilation"])
        original = module.command
        with mock.patch.dict("sys.modules", {"osd_alloc_hint_native_encoder": module}):
            clients.prepare(Path("/work"), Path("/tools/osd_writesame_native_encoder.cc"))
        self.assertEqual(ran, ["development-packages", clients.CONFIGURED])
        self.assertIs(module.command, original)
        self.assertEqual(module.target, clients.PREPARED_TARGET)

    def test_a_preparation_without_the_configuration_is_refused(self):
        module, _ = self.encoder(["development-packages"])
        with mock.patch.dict("sys.modules", {"osd_alloc_hint_native_encoder": module}):
            with self.assertRaisesRegex(clients.ClientError, clients.CONFIGURED):
                clients.prepare(Path("/work"), Path("/tools/x.cc"))

    def test_every_client_test_has_its_client(self):
        self.assertEqual(set(native_test_results.STAGED_CLIENT_TESTS.values()),
                         {variable for _, _, variable in clients.CLIENTS})
        for _, wrapper, _ in clients.CLIENTS:
            self.assertTrue((ROOT / "tools" / wrapper).is_file(), wrapper)


class WorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ceph = job(WORKFLOW.read_text(encoding="utf-8"), "ceph")

    def test_the_staging_step_names_each_client_by_its_fixture_input(self):
        stage = step(self.ceph, "Stage the native OSD clients")
        self.assertIn("if: matrix.osd_native_clients == '1'", stage)
        self.assertIn('python3 tools/osd_native_clients.py verify --clients "$clients"', stage)
        outputs = dict(re.findall(r'echo "([a-z0-9_]+)=\$clients/([a-z0-9-]+)"', stage))
        self.assertEqual(outputs, {variable.lower(): name for name, _, variable in clients.CLIENTS})

    def test_only_a_staging_row_touches_the_clients(self):
        for name in ("Name the native OSD clients' cache entry", "Restore the native OSD clients",
                     "Build the native OSD clients", "Stage the native OSD clients"):
            with self.subTest(step=name):
                self.assertIn("matrix.osd_native_clients == '1'", step(self.ceph, name))

    def test_only_the_scheduled_run_writes_the_cache_and_a_restored_entry_is_checked(self):
        save = step(self.ceph, "Save the native OSD clients")
        self.assertIn("if: github.event_name == 'schedule' && steps.clients_build.outcome == 'success'", save)
        checked = step(self.ceph, "Check the restored native OSD clients")
        self.assertIn("python3 tools/osd_native_clients.py verify", checked)
        built = step(self.ceph, "Build the native OSD clients")
        self.assertIn("steps.clients_cached.outputs.ready != 'true'", built)
        self.assertIn("python3 tools/osd_native_clients.py verify", built)
        self.assertIn('--volume "$GITHUB_WORKSPACE/tools:/clients-tools:ro"', built)
        # The clients come from the tested checkout, before the fixture runner.
        self.assertLess(self.ceph.index("ref: ${{ inputs.ref }}"), self.ceph.index("- name: Build the native OSD clients"))
        self.assertLess(self.ceph.index("- name: Stage the native OSD clients"),
                        self.ceph.index("- name: Real MON, MGR and opt-in OSD protocol verification"))


if __name__ == "__main__":
    unittest.main()
