"""Tests of the native OSD client builder (tools/osd_native_clients.py)."""
import contextlib
import hashlib
import io
import json
import subprocess
from pathlib import Path
import tempfile
import types
import unittest
from unittest import mock

import build_sparse_read_oracle
import osd_native_clients as clients



class ClientTreeTest(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.root = Path(self.scratch.name)
        (self.root / "tools").mkdir()
        for name in {wrapper for _, wrapper, _ in clients.CLIENTS}:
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

    def test_present_clients_are_not_built_again(self):
        with mock.patch.object(clients.subprocess, "run") as run:
            inputs = clients.prepared(self.root, self.clients)
            run.assert_not_called()
            self.assertEqual(set(inputs), {variable for _, _, variable in clients.CLIENTS})
            for name, wrapper, variable in clients.CLIENTS:
                self.assertEqual(Path(inputs[variable]), (self.clients / name).resolve())
            # A changed wrapper needs another client. A build that does not
            # give it is an error.
            (self.root / "tools" / wrapper).write_text("// changed\n")
            with self.assertRaises(clients.ClientError):
                clients.prepared(self.root, self.clients)
            run.assert_called_once()


class PreparationTest(unittest.TestCase):
    def encoder(self, labels):
        """A stand-in of osd_alloc_hint_native_encoder whose build runs labels."""
        module = types.ModuleType("osd_alloc_hint_native_encoder")
        ran = []
        module.command = lambda argv, cwd, label, env=None: ran.append(label) or ""

        def build(root, wrapper, build_target="", output_name="", status=None):
            module.target = build_target
            for label in labels:
                module.command(["dnf", "install", "cmake"], root, label)
        module.build = build
        return module, ran

    def test_the_preparation_stops_after_the_cmake_configuration(self):
        module, ran = self.encoder(["development-packages", clients.CONFIGURED, "native-encoder-compilation"])
        original = module.command
        with mock.patch.dict("sys.modules", {"osd_alloc_hint_native_encoder": module}), \
                mock.patch.object(clients, "install_packages", side_effect=lambda *args: ran.append("development-packages")):
            clients.prepare(Path("/work"), Path("/tools/osd_writesame_native_encoder.cc"))
        self.assertEqual(ran, ["development-packages", clients.CONFIGURED])
        self.assertIs(module.command, original)
        self.assertEqual(module.target, clients.PREPARED_TARGET)

    def test_a_preparation_without_the_configuration_is_refused(self):
        module, ran = self.encoder(["development-packages"])
        with mock.patch.dict("sys.modules", {"osd_alloc_hint_native_encoder": module}), \
                mock.patch.object(clients, "install_packages", side_effect=lambda *args: ran.append("development-packages")):
            with self.assertRaisesRegex(clients.ClientError, clients.CONFIGURED):
                clients.prepare(Path("/work"), Path("/tools/x.cc"))

    def test_install_keeps_package_inputs_and_bounds_parallelism(self):
        args = ["dnf", "--disablerepo=*", "install", "cmake"]
        with tempfile.TemporaryDirectory() as root, mock.patch.object(subprocess, "run") as run:
            run.return_value.returncode = 0
            clients.install_packages(args, Path(root), None)
            self.assertEqual(run.call_args.args[0], ["dnf", "--setopt=max_parallel_downloads=10", *args[1:]])
            self.assertEqual(run.call_args.kwargs["timeout"], 25 * 60)
            self.assertEqual(run.call_args.kwargs["env"]["PYTHONUNBUFFERED"], "1")

    def test_failed_install_prevents_configuration_and_reports_only_the_phase(self):
        def timeout(*args, **kwargs):
            kwargs["stdout"].write("Downloading Packages: private details\n")
            raise subprocess.TimeoutExpired("dnf", 1500)

        for failure in (timeout, lambda *a, **kw: subprocess.CompletedProcess([], 1)):
            module, ran = self.encoder(["development-packages", clients.CONFIGURED])
            original = module.command
            output = io.StringIO()
            with tempfile.TemporaryDirectory() as root, contextlib.redirect_stdout(output), \
                    mock.patch.dict("sys.modules", {"osd_alloc_hint_native_encoder": module}), \
                    mock.patch.object(subprocess, "run", side_effect=failure):
                with self.assertRaisesRegex(clients.ClientError, "timed out" if failure is timeout else "exit=1"):
                    clients.prepare(Path(root), Path("wrapper.cc"))
                self.assertEqual((Path(root) / "stage.txt").read_text(), "development-packages\n")
            self.assertEqual(ran, [])
            self.assertIs(module.command, original)
            if failure is timeout:
                self.assertIn("Downloading Packages", output.getvalue())
                self.assertNotIn("private details", output.getvalue())


if __name__ == "__main__":
    unittest.main()
