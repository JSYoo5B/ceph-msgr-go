import contextlib
import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import go_cache

LINUX = {"RUNNER_OS": "Linux", "RUNNER_ARCH": "X64", "ImageOS": "ubuntu26"}
GO_ENV = {"GOMODCACHE": "/home/runner/go/pkg/mod", "GOCACHE": "/home/runner/.cache/go-build", "GOVERSION": "go1.27.4"}
REV = "a" * 40
NEXT = "b" * 40
DEPS = "0" * 32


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


def commit(root, message):
    subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "commit", "-q",
                    "--no-gpg-sign", "-m", message], cwd=root, check=True)


class OutputsTest(unittest.TestCase):
    def test_a_dependency_family_keeps_its_key_across_revisions(self):
        # Every family outside REVISION_FAMILIES (Code quality, platform
        # checks) keeps the key it had before revision families existed.
        values = go_cache.outputs("tooling", LINUX, GO_ENV, "0123", REV)
        self.assertEqual(values["path"], "/home/runner/go/pkg/mod\n/home/runner/.cache/go-build")
        self.assertEqual(values["prefix"], "go-v1-tooling-Linux-X64-ubuntu26-")
        self.assertEqual(values["key"], "go-v1-tooling-Linux-X64-ubuntu26-go1.27.4-0123")
        self.assertEqual(values["revision"], REV)
        self.assertEqual(go_cache.outputs("tooling", LINUX, GO_ENV, "0123", NEXT)["key"], values["key"])

    def test_a_revision_family_advances_with_source_only_revisions(self):
        self.assertEqual(go_cache.REVISION_FAMILIES, {"basic", "fixture"})
        first = go_cache.outputs("basic", LINUX, GO_ENV, DEPS, REV)
        self.assertEqual(first["key"], "go-v1-basic-Linux-X64-ubuntu26-go1.27.4-%s-%s" % (DEPS, REV))
        self.assertEqual(first["prefix"].split("\n"),
                         ["go-v1-basic-Linux-X64-ubuntu26-go1.27.4-%s-" % DEPS, "go-v1-basic-Linux-X64-ubuntu26-"])
        # Same go.mod/go.sum, new source: a new key, so the new revision's
        # writer can save, and its restore finds the previous revision's entry.
        second = go_cache.outputs("basic", LINUX, GO_ENV, DEPS, NEXT)
        self.assertNotEqual(second["key"], first["key"])
        self.assertEqual(second["prefix"], first["prefix"])
        self.assertTrue(first["key"].startswith(second["prefix"].split("\n")[0]))
        # Changed dependency files: the exact-dependency prefix misses, the
        # family scope still restores the older entry's modules and outputs.
        bumped = go_cache.outputs("basic", LINUX, GO_ENV, "1" * 32, NEXT)
        self.assertFalse(first["key"].startswith(bumped["prefix"].split("\n")[0]))
        self.assertTrue(first["key"].startswith(bumped["prefix"].split("\n")[1]))
        # Another toolchain release keeps the scope too.
        newer = go_cache.outputs("basic", LINUX, dict(GO_ENV, GOVERSION="go1.27.5"), DEPS, NEXT)
        self.assertTrue(first["key"].startswith(newer["prefix"].split("\n")[-1]))
        self.assertEqual(go_cache.revision_scope(first["key"]), "go-v1-basic-Linux-X64-ubuntu26-")

    def test_runners_without_an_image_name(self):
        windows = {"RUNNER_OS": "Windows", "RUNNER_ARCH": "X64"}
        go_env = dict(GO_ENV, GOMODCACHE=r"C:\Users\runneradmin\go\pkg\mod")
        values = go_cache.outputs("platform-unit-1.25.0", windows, go_env, "ab", REV)
        self.assertEqual(values["key"], "go-v1-platform-unit-1.25.0-Windows-X64-go1.27.4-ab")
        self.assertIn(r"C:\Users\runneradmin\go\pkg\mod", values["path"].split("\n"))

    def test_families_and_go_environments_are_refused(self):
        for family in ("", "Basic", "lint/.", "a b", "-x", "basic,other"):
            with self.subTest(family=family), self.assertRaises(ValueError):
                go_cache.outputs(family, LINUX, GO_ENV, "0", REV)
        for change in ({"GOCACHE": "off"}, {"GOMODCACHE": ""}, {"GOVERSION": "devel go1.28-abc"},
                       {"GOVERSION": ""}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                go_cache.outputs("basic", LINUX, dict(GO_ENV, **change), "0", REV)
        with self.assertRaises(ValueError):
            go_cache.outputs("basic", {"RUNNER_OS": "Linux"}, GO_ENV, "0", REV)
        for revision in ("", "HEAD", "A" * 40, "a" * 39, "main"):
            with self.subTest(revision=revision), self.assertRaises(ValueError):
                go_cache.outputs("basic", LINUX, GO_ENV, "0", revision)

    def test_github_output_round_trips_multiline_values(self):
        values = go_cache.outputs("basic", LINUX, GO_ENV, "0", REV)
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
        head = go_cache.head_revision(go_cache.ROOT)
        self.assertEqual(values["revision"], head)
        self.assertRegex(values["key"], r"^go-v1-basic-Linux-X64-ubuntu26-go\d+\.\d+(\.\d+)?-[0-9a-f]{32}-%s$" % head)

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
            commit(tested, "tested")
            self.assertFalse((tested / "tools" / "go_cache.py").exists())
            copy = Path(directory) / "runner-temp" / "go_cache.py"
            copy.parent.mkdir()
            shutil.copy(go_cache.ROOT / "tools" / "go_cache.py", copy)
            target = Path(directory) / "output"
            env = dict(os.environ, GITHUB_OUTPUT=str(target), **LINUX)
            subprocess.run([sys.executable, str(copy), "locate", "fixture"], env=env, check=True,
                           capture_output=True, cwd=tested)
            values = parse_output(target.read_text(encoding="utf-8"))
            expected = go_cache.dependency_hash(tested, ["go.mod", "integration/fixture/go.sum"])
            self.assertEqual(values["revision"], go_cache.head_revision(tested))
            self.assertTrue(values["key"].endswith("-%s-%s" % (expected, values["revision"])), values["key"])
            self.assertNotEqual(expected, go_cache.dependency_hash(go_cache.ROOT, go_cache.dependency_files(go_cache.ROOT)))

    def test_a_source_only_commit_moves_only_the_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            tested = Path(directory) / "tested"
            (tested / "leaf").mkdir(parents=True)
            (tested / "go.mod").write_text("module example.invalid/tested\n\ngo 1.25.0\n")
            (tested / "leaf" / "leaf.go").write_text("package leaf\n\nconst A = 1\n")
            subprocess.run(["git", "init", "-q"], cwd=tested, check=True)
            subprocess.run(["git", "add", "go.mod", "leaf/leaf.go"], cwd=tested, check=True)
            commit(tested, "first")

            def locate():
                target = Path(directory) / "output"
                target.write_text("")
                env = dict(os.environ, GITHUB_OUTPUT=str(target), **LINUX)
                subprocess.run([sys.executable, str(go_cache.ROOT / "tools" / "go_cache.py"), "locate", "fixture"],
                               env=env, check=True, capture_output=True, cwd=tested)
                return parse_output(target.read_text(encoding="utf-8"))
            first = locate()
            (tested / "leaf" / "leaf.go").write_text("package leaf\n\nconst A = 2\n")
            subprocess.run(["git", "add", "leaf/leaf.go"], cwd=tested, check=True)
            commit(tested, "source only")
            second = locate()
        self.assertNotEqual(first["revision"], second["revision"])
        self.assertEqual(first["key"][:-40], second["key"][:-40])
        self.assertEqual(second["key"], second["prefix"].split("\n")[0] + second["revision"])
        self.assertTrue(first["key"].startswith(second["prefix"].split("\n")[0]))


def entry(identifier, key, created, ref="refs/heads/main"):
    return {"id": identifier, "key": key, "ref": ref, "created_at": created}


SCOPE = "go-v1-basic-Linux-X64-ubuntu24-"
OLD = SCOPE + "go1.27.4-%s-%s" % (DEPS, REV)
NEW = SCOPE + "go1.27.4-%s-%s" % (DEPS, NEXT)


class PruneTest(unittest.TestCase):
    def test_older_entries_of_the_saved_family_are_superseded(self):
        entries = [
            entry(1, OLD, "2026-12-06T01:00:00Z"),
            # The family's key from before revision families, and an older
            # toolchain and dependency set: all replaced by the new entry.
            entry(2, SCOPE + "go1.27.4-" + DEPS, "2026-12-01T00:00:00Z"),
            entry(3, SCOPE + "go1.27.3-%s-%s" % ("1" * 32, "c" * 40), "2026-11-30T00:00:00Z"),
            entry(4, NEW, "2026-12-06T02:00:00Z"),
            # A newer revision saved by a concurrent run stays.
            entry(5, SCOPE + "go1.27.4-%s-%s" % (DEPS, "d" * 40), "2026-12-06T03:00:00Z"),
            # Another family, runner image or ref is never touched.
            entry(6, "go-v1-basic-linux-x64-" + "go1.27.4-" + DEPS, "2026-12-01T00:00:00Z"),
            entry(7, "go-v1-fixture-Linux-X64-ubuntu24-go1.27.4-%s-%s" % (DEPS, REV), "2026-12-01T00:00:00Z"),
            entry(8, OLD, "2026-12-01T00:00:00Z", ref="refs/pull/7/merge"),
        ]
        self.assertEqual(go_cache.superseded(entries, NEW, "refs/heads/main"), [1, 2, 3])

    def test_nothing_is_deleted_without_the_saved_entry(self):
        entries = [entry(1, OLD, "2026-12-06T01:00:00Z")]
        self.assertEqual(go_cache.superseded(entries, NEW, "refs/heads/main"), [])
        self.assertEqual(go_cache.superseded([entry(4, NEW, "2026-12-06T02:00:00Z", ref="refs/pull/7/merge")] + entries,
                                             NEW, "refs/heads/main"), [])

    def test_only_revision_keys_are_pruned(self):
        for key in ("go-v1-tooling-Linux-X64-ubuntu24-go1.27.4-" + DEPS, NEW[:-1], "go-v1-basic-", ""):
            with self.subTest(key=key), self.assertRaises(ValueError):
                go_cache.revision_scope(key)

    def test_prune_lists_each_family_and_deletes_what_it_supersedes(self):
        fixture = "go-v1-fixture-Linux-X64-ubuntu24-go1.27.4-%s-%s" % (DEPS, NEXT)
        listing = {
            SCOPE: [entry(1, OLD, "2026-12-06T01:00:00Z"), entry(4, NEW, "2026-12-06T02:00:00Z")],
            "go-v1-fixture-Linux-X64-ubuntu24-": [entry(9, fixture[:-40] + REV, "2026-12-06T01:00:00Z")],
        }
        asked, deleted = [], []

        def list_entries(repository, ref, scope):
            asked.append((repository, ref, scope))
            return listing[scope]
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            found = go_cache.prune("o/r", "refs/heads/main", [NEW, fixture], list_entries, deleted.append)
        self.assertIn("deleted cache 1, superseded by " + NEW, printed.getvalue())
        self.assertIn(fixture + " is not listed on refs/heads/main; nothing deleted", printed.getvalue())
        self.assertEqual(found, [1])
        self.assertEqual(deleted, [1])
        self.assertEqual(asked, [("o/r", "refs/heads/main", SCOPE),
                                 ("o/r", "refs/heads/main", "go-v1-fixture-Linux-X64-ubuntu24-")])

    def test_the_listing_and_deletion_requests(self):
        listed = "11\t%s\trefs/heads/main\t2026-12-06T01:00:00Z\n12\t%s\trefs/heads/main\t2026-12-06T02:00:00Z\n" % (
            OLD, NEW)
        calls = []

        def run(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, stdout=listed if "--paginate" in command else "")
        with mock.patch.object(go_cache.subprocess, "run", run), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(go_cache.prune("o/r", "refs/heads/main", [NEW]), [11])
        self.assertEqual(calls, [
            ["gh", "api", "--paginate", "-X", "GET", "repos/o/r/actions/caches", "-f", "ref=refs/heads/main",
             "-f", "key=" + SCOPE, "-f", "per_page=100",
             "--jq", ".actions_caches[] | [.id, .key, .ref, .created_at] | @tsv"],
            ["gh", "api", "-X", "DELETE", "repos/o/r/actions/caches/11"]])


class CensusTest(unittest.TestCase):
    def make(self, root, files):
        for name, size in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"x" * size)

    def test_restored_downloaded_compiled_and_trimmed(self):
        with tempfile.TemporaryDirectory() as directory:
            modules, build = Path(directory) / "mod", Path(directory) / "build"
            self.make(modules, {"cache/download/example.com/a/@v/v1.0.0.zip": 10,
                                "cache/download/example.com/a/@v/v1.0.0.mod": 3,
                                "example.com/a@v1.0.0/a.go": 5})
            self.make(build, {"00/aa-a": 1, "00/aa-d": 20, "01/bb-a": 1, "01/bb-d": 30, "trim.txt": 2, "README": 4})
            before = go_cache.snapshot(modules, build)
            self.assertEqual(before["modules"], {"example.com/a/@v/v1.0.0.zip": 10})
            self.assertEqual(sorted(before["build"]), ["00/aa-a", "00/aa-d", "01/bb-a", "01/bb-d"])
            self.make(modules, {"cache/download/example.com/b/@v/v2.0.0.zip": 7})
            self.make(build, {"02/cc-a": 1, "02/cc-d": 40, "03/dd-a": 1})
            (build / "01" / "bb-a").unlink()
            (build / "01" / "bb-d").unlink()
            result = go_cache.census(before, go_cache.snapshot(modules, build))
        self.assertEqual(result["downloaded"], 1)
        self.assertEqual(result["compiled"], 2)
        self.assertEqual(result["added"], 4)
        self.assertEqual(result["modules"], {"restored": 1, "restored_bytes": 10, "added": 1, "added_bytes": 7,
                                             "removed": 0})
        self.assertEqual(result["build"], {"restored": 4, "restored_bytes": 52, "added": 3, "added_bytes": 42,
                                           "removed": 2, "actions": 2, "restored_actions": 2})
        self.assertIn("| Build actions (compile, vet, link, test results) | 2 | 2 | |",
                      go_cache.census_summary(result))

    def test_a_cold_job_and_an_identical_warm_job(self):
        with tempfile.TemporaryDirectory() as directory:
            modules, build = Path(directory) / "mod", Path(directory) / "build"
            cold = go_cache.snapshot(modules, build)
            self.assertEqual(cold, {"modules": {}, "build": {}})
            self.make(build, {"00/aa-a": 1, "00/aa-d": 2})
            self.assertEqual(go_cache.census(cold, go_cache.snapshot(modules, build))["compiled"], 1)
            warm = go_cache.snapshot(modules, build)
            self.assertEqual(go_cache.census(warm, go_cache.snapshot(modules, build))["added"], 0)

    def test_record_and_report_write_the_outputs_and_summary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            modules, build = root / "mod", root / "build"
            env = dict(os.environ, GO_CACHE_PATHS="%s\n%s\n" % (modules, build),
                       GITHUB_OUTPUT=str(root / "output"), GITHUB_STEP_SUMMARY=str(root / "summary"))
            script = [sys.executable, str(go_cache.ROOT / "tools" / "go_cache.py"), "census"]
            subprocess.run(script + ["record", str(root / "state.json")], env=env, check=True, capture_output=True)
            self.make(build, {"00/aa-a": 1, "00/aa-d": 2})
            subprocess.run(script + ["report", str(root / "state.json")], env=env, check=True, capture_output=True)
            self.assertEqual(parse_output((root / "output").read_text(encoding="utf-8")),
                             {"downloaded": "0", "compiled": "1", "added": "2"})
            self.assertIn("### Go cache work", (root / "summary").read_text(encoding="utf-8"))
            missing = dict(env, GO_CACHE_PATHS=str(build))
            # A failed measurement warns and never fails the job.
            warned = subprocess.run(script + ["report", str(root / "absent.json")], env=env, capture_output=True,
                                    text=True, check=True)
            self.assertIn("::warning::Go cache census report failed", warned.stdout)
            warned = subprocess.run(script + ["record", str(root / "state.json")], env=missing, capture_output=True,
                                    text=True, check=True)
            self.assertIn("::warning::Go cache census record failed", warned.stdout)


if __name__ == "__main__":
    unittest.main()
