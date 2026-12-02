import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import go_cache

LINUX = {"RUNNER_OS": "Linux", "RUNNER_ARCH": "X64", "ImageOS": "ubuntu26"}
GO_ENV = {"GOMODCACHE": "/home/runner/go/pkg/mod", "GOCACHE": "/home/runner/.cache/go-build", "GOVERSION": "go1.27.4"}


def parse_output(text):
    """GITHUB_OUTPUT text as the runner reads it: name<<delimiter blocks."""
    values = {}
    lines = text.split("\n")
    index = 0
    while index < len(lines) and lines[index]:
        name, delimiter = lines[index].split("<<", 1)
        end = lines.index(delimiter, index + 1)
        values[name] = "\n".join(lines[index + 1:end])
        index = end + 1
    return values


class OutputsTest(unittest.TestCase):
    def test_key_prefix_and_both_paths(self):
        values = go_cache.outputs("basic", LINUX, GO_ENV, "0123")
        self.assertEqual(values["path"], "/home/runner/go/pkg/mod\n/home/runner/.cache/go-build")
        self.assertEqual(values["prefix"], "go-v1-basic-Linux-X64-ubuntu26-")
        self.assertEqual(values["key"], "go-v1-basic-Linux-X64-ubuntu26-go1.27.4-0123")
        self.assertTrue(values["key"].startswith(values["prefix"]))

    def test_runners_without_an_image_name(self):
        windows = {"RUNNER_OS": "Windows", "RUNNER_ARCH": "X64"}
        go_env = dict(GO_ENV, GOMODCACHE=r"C:\Users\runneradmin\go\pkg\mod")
        values = go_cache.outputs("platform-unit-1.25.0", windows, go_env, "ab")
        self.assertEqual(values["key"], "go-v1-platform-unit-1.25.0-Windows-X64-go1.27.4-ab")
        self.assertIn(r"C:\Users\runneradmin\go\pkg\mod", values["path"].split("\n"))

    def test_families_and_go_environments_are_refused(self):
        for family in ("", "Basic", "lint/.", "a b", "-x", "basic,other"):
            with self.subTest(family=family), self.assertRaises(ValueError):
                go_cache.outputs(family, LINUX, GO_ENV, "0")
        for change in ({"GOCACHE": "off"}, {"GOMODCACHE": ""}, {"GOVERSION": "devel go1.28-abc"},
                       {"GOVERSION": ""}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                go_cache.outputs("basic", LINUX, dict(GO_ENV, **change), "0")
        with self.assertRaises(ValueError):
            go_cache.outputs("basic", {"RUNNER_OS": "Linux"}, GO_ENV, "0")

    def test_github_output_round_trips_multiline_values(self):
        values = go_cache.outputs("basic", LINUX, GO_ENV, "0")
        self.assertEqual(parse_output(go_cache.github_output(values)), values)


class DependencyHashTest(unittest.TestCase):
    def test_line_endings_names_and_content(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "a").mkdir()
            (root / "go.sum").write_bytes(b"x v1 h1:a\n")
            (root / "a" / "go.sum").write_bytes(b"y v1 h1:b\n")
            names = ["a/go.sum", "go.sum"]
            unix = go_cache.dependency_hash(root, names)
            (root / "go.sum").write_bytes(b"x v1 h1:a\r\n")
            self.assertEqual(go_cache.dependency_hash(root, names), unix)
            (root / "go.sum").write_bytes(b"x v1 h1:c\n")
            self.assertNotEqual(go_cache.dependency_hash(root, names), unix)
            (root / "go.sum").write_bytes(b"x v1 h1:a\n")
            (root / "b").mkdir()
            (root / "b" / "go.sum").write_bytes(b"y v1 h1:b\n")
            self.assertNotEqual(go_cache.dependency_hash(root, ["b/go.sum", "go.sum"]), unix)

    def test_the_repository_dependency_files(self):
        names = go_cache.dependency_files(go_cache.ROOT)
        self.assertIn("go.sum", names)
        self.assertIn("integration/fixture/go.sum", names)
        self.assertIn("integration/fixture/go.mod", names)
        self.assertTrue(all(Path(name).name in ("go.mod", "go.sum") for name in names))


@unittest.skipUnless(shutil.which("go"), "needs a Go toolchain")
class LocateTest(unittest.TestCase):
    def test_locate_writes_the_outputs_of_the_active_go(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "output"
            env = dict(os.environ, GITHUB_OUTPUT=str(target), **LINUX)
            subprocess.run([sys.executable, str(go_cache.ROOT / "tools" / "go_cache.py"), "locate", "basic"],
                           env=env, check=True, capture_output=True, cwd=go_cache.ROOT)
            values = parse_output(target.read_text(encoding="utf-8"))
        go_env = go_cache.go_environment(go_cache.ROOT)
        self.assertEqual(values["path"].split("\n"), [go_env["GOMODCACHE"], go_env["GOCACHE"]])
        self.assertRegex(values["key"], r"^go-v1-basic-Linux-X64-ubuntu26-go\d+\.\d+(\.\d+)?-[0-9a-f]{32}$")

    def test_a_trusted_copy_keys_a_tested_tree_without_the_locator(self):
        # A /ci run request may test a head from before tools/go_cache.py:
        # the workflow runs its own copy from outside that tree, which keys
        # the entry by the tested tree's dependency files.
        with tempfile.TemporaryDirectory() as directory:
            tested = Path(directory) / "tested"
            (tested / "integration" / "fixture").mkdir(parents=True)
            (tested / "go.mod").write_text("module example.invalid/tested\n\ngo 1.25.0\n")
            (tested / "integration" / "fixture" / "go.sum").write_text("x v1 h1:a\n")
            subprocess.run(["git", "init", "-q"], cwd=tested, check=True)
            subprocess.run(["git", "add", "go.mod", "integration/fixture/go.sum"], cwd=tested, check=True)
            self.assertFalse((tested / "tools" / "go_cache.py").exists())
            copy = Path(directory) / "runner-temp" / "go_cache.py"
            copy.parent.mkdir()
            shutil.copy(go_cache.ROOT / "tools" / "go_cache.py", copy)
            target = Path(directory) / "output"
            env = dict(os.environ, GITHUB_OUTPUT=str(target), **LINUX)
            subprocess.run([sys.executable, str(copy), "locate", "fixture"], env=env, check=True,
                           capture_output=True, cwd=tested)
            key = parse_output(target.read_text(encoding="utf-8"))["key"]
            expected = go_cache.dependency_hash(tested, ["go.mod", "integration/fixture/go.sum"])
            self.assertTrue(key.endswith("-" + expected), key)
            self.assertNotEqual(expected, go_cache.dependency_hash(go_cache.ROOT, go_cache.dependency_files(go_cache.ROOT)))


if __name__ == "__main__":
    unittest.main()
