import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock
import zipfile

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

    def test_a_namespace_is_disjoint_from_production(self):
        namespaced = dict(LINUX, GO_CACHE_NAMESPACE="exp408")
        production = go_cache.outputs("basic", LINUX, GO_ENV, DEPS, REV)
        isolated = go_cache.outputs("basic", namespaced, GO_ENV, DEPS, REV)
        self.assertEqual(isolated["key"], "go-v1+exp408-basic-Linux-X64-ubuntu26-go1.27.4-%s-%s" % (DEPS, REV))
        self.assertEqual(isolated["prefix"].split("\n"),
                         ["go-v1+exp408-basic-Linux-X64-ubuntu26-go1.27.4-%s-" % DEPS,
                          "go-v1+exp408-basic-Linux-X64-ubuntu26-"])
        # Neither side's restore prefixes match the other's keys.
        for prefix in production["prefix"].split("\n"):
            self.assertFalse(isolated["key"].startswith(prefix), prefix)
        for prefix in isolated["prefix"].split("\n"):
            self.assertFalse(production["key"].startswith(prefix), prefix)
        other = go_cache.outputs("basic", dict(LINUX, GO_CACHE_NAMESPACE="exp4"), GO_ENV, DEPS, REV)
        for prefix in other["prefix"].split("\n"):
            self.assertFalse(isolated["key"].startswith(prefix), prefix)
        self.assertEqual(go_cache.revision_scope(isolated["key"]), "go-v1+exp408-basic-Linux-X64-ubuntu26-")
        # A dependency family takes the namespace too; an empty one is production.
        self.assertEqual(go_cache.outputs("tooling", namespaced, GO_ENV, "0", REV)["prefix"],
                         "go-v1+exp408-tooling-Linux-X64-ubuntu26-")
        self.assertEqual(go_cache.outputs("basic", dict(LINUX, GO_CACHE_NAMESPACE=""), GO_ENV, DEPS, REV), production)
        for namespace in ("Exp", "a-b", "a+b", "a" * 25, " x", "x,y"):
            with self.subTest(namespace=namespace), self.assertRaises(ValueError):
                go_cache.outputs("basic", dict(LINUX, GO_CACHE_NAMESPACE=namespace), GO_ENV, DEPS, REV)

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

    def test_a_namespace_prunes_only_its_own_entries(self):
        isolated_scope = "go-v1+exp408-basic-Linux-X64-ubuntu24-"
        isolated_old = isolated_scope + "go1.27.4-%s-%s" % (DEPS, REV)
        isolated_new = isolated_scope + "go1.27.4-%s-%s" % (DEPS, NEXT)
        entries = [entry(1, OLD, "2026-12-06T01:00:00Z"), entry(2, isolated_old, "2026-12-06T01:30:00Z"),
                   entry(3, isolated_new, "2026-12-06T02:00:00Z"), entry(4, NEW, "2026-12-06T03:00:00Z")]
        self.assertEqual(go_cache.superseded(entries, isolated_new, "refs/heads/main"), [2])
        self.assertEqual(go_cache.superseded(entries, NEW, "refs/heads/main"), [1])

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


class DropTest(unittest.TestCase):
    def test_only_the_named_namespace_is_deleted(self):
        listed = [entry(1, "go-v1+exp408-basic-Linux-X64-ubuntu24-go1.27.4-%s-%s" % (DEPS, REV), "t"),
                  entry(2, "go-v1+exp408-fixture-Linux-X64-ubuntu24-go1.27.4-%s-%s" % (DEPS, REV), "t"),
                  # Whatever the listing returns, nothing outside the
                  # namespace or the default branch goes.
                  entry(3, OLD, "t"), entry(4, "go-v1+exp4-basic-Linux-X64-ubuntu24-", "t"),
                  entry(5, "go-v1+exp408-basic-x", "t", ref="refs/pull/7/merge")]
        for item in listed[:2]:
            item["ref"] = "refs/heads/develop"
        listed.append(entry(6, listed[0]["key"], "t"))
        asked, deleted = [], []

        def list_entries(repository, ref, scope):
            asked.append((repository, ref, scope))
            return listed
        with mock.patch.object(subprocess, "check_output", return_value="develop\n"), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(go_cache.drop("o/r", "exp408", list_entries, deleted.append), [1, 2])
        self.assertEqual(deleted, [1, 2])
        self.assertEqual(asked, [("o/r", "refs/heads/develop", "go-v1+exp408-")])

    def test_production_and_malformed_namespaces_are_refused(self):
        def refuse(*_):
            raise AssertionError("listed or deleted")
        for namespace in ("", None, "Exp", "exp-1", "a" * 25):
            with self.subTest(namespace=namespace), self.assertRaises(ValueError):
                go_cache.drop("o/r", namespace, refuse, refuse)


COMPILE_PLAN = r"""mkdir -p $WORK/b002/

#
# example.invalid/leaf
#

cat >$WORK/b002/importcfg << 'EOF' # internal
# import config
EOF
/usr/local/go/pkg/tool/linux_amd64/compile -o $WORK/b002/_pkg_.a -trimpath "$WORK/b002=>" -p example.invalid/leaf -lang=go1.25 -complete
mkdir -p $WORK/b001/

#
# example.invalid/cmd/one
#

cat >$WORK/b001/importcfg << 'EOF' # internal
# import config
packagefile example.invalid/leaf=$WORK/b002/_pkg_.a
EOF
/usr/local/go/pkg/tool/linux_amd64/compile -o $WORK/b001/_pkg_.a -trimpath "$WORK/b001=>" -p main -lang=go1.25
/usr/local/go/pkg/tool/linux_amd64/compile -o $WORK/b003/_pkg_.a -p example.invalid/bare
/usr/local/go/pkg/tool/linux_amd64/link -o $WORK/b001/exe/a.out -importcfg $WORK/b001/importcfg.link -p main
/usr/local/go/pkg/tool/linux_amd64/vet $WORK/b004/vet.cfg -p example.invalid/vetted
"""

# `go build -n` on Windows as Go go1.25.0 and go1.27.4 print it: the package
# header comes from src/cmd/go/internal/work/exec.go, the compiler arguments
# from gc.go and the command line from joinUnambiguously and fmtCmd in
# shell.go. The tool path is filepath.Join(build.ToolDir, "compile") + ".exe";
# joinUnambiguously prints any argument that strconv.Quote changes beyond the
# two quotes in its quoted form, so the backslashes of a Windows path come out
# doubled inside quotes, and fmtCmd replaces that quoted form of the work
# directory with $WORK too. mkdir and cat lines are formatted directly, with
# single backslashes. The last compiler path has a space, which
# joinUnambiguously quotes on every platform.
WINDOWS_PLAN = r"""mkdir -p $WORK\b002\

#
# example.invalid/win
#

cat >$WORK\b002\importcfg << 'EOF' # internal
# import config
EOF
"C:\\hostedtoolcache\\windows\\go\\1.25.0\\x64\\pkg\\tool\\windows_amd64\\compile.exe" -o "$WORK\\b002\\_pkg_.a" -trimpath "$WORK\\b002=>" -p example.invalid/win -lang=go1.25 -complete -buildid abc/abc -goversion go1.25.0 -c=4 -nolocalimports -importcfg "$WORK\\b002\\importcfg" -pack "D:\\a\\tested\\win\\win.go"
"C:\\hostedtoolcache\\windows\\go\\1.25.0\\x64\\pkg\\tool\\windows_amd64\\buildid.exe" -w "$WORK\\b002\\_pkg_.a" # internal
mkdir -p $WORK\b001\

#
# example.invalid/cmd/win
#

"C:\\hostedtoolcache\\windows\\go\\1.27.4\\x64\\pkg\\tool\\windows_amd64\\compile.exe" -o "$WORK\\b001\\_pkg_.a" -trimpath "$WORK\\b001=>" -p main -lang=go1.25 -complete -pack "D:\\a\\tested\\cmd\\win\\main.go"
"C:\\hostedtoolcache\\windows\\go\\1.27.4\\x64\\pkg\\tool\\windows_amd64\\link.exe" -o "$WORK\\b001\\exe\\a.out.exe" -importcfg "$WORK\\b001\\importcfg.link" -p main
"/opt/go root/pkg/tool/linux_amd64/compile" -o $WORK/b003/_pkg_.a -trimpath "$WORK/b003=>" -p example.invalid/space -lang=go1.25
"""


class ProbeTest(unittest.TestCase):
    def test_compile_lines_only(self):
        # A command package is named by its header, not the compiler's -p
        # main; an invocation without a header keeps -p.
        self.assertEqual(go_cache.compiled_packages(COMPILE_PLAN),
                         ["example.invalid/leaf", "example.invalid/cmd/one", "example.invalid/bare"])
        self.assertEqual(go_cache.compiled_packages(""), [])

    def test_quoted_compiler_paths(self):
        expected = ["example.invalid/win", "example.invalid/cmd/win", "example.invalid/space"]
        self.assertEqual(go_cache.compiled_packages(WINDOWS_PLAN), expected)
        self.assertEqual(go_cache.compiled_packages(WINDOWS_PLAN.replace("\n", "\r\n")), expected)

    def test_only_the_compiler_as_the_first_word_counts(self):
        tool = r'"C:\\go\\pkg\\tool\\windows_amd64\\'
        for line in (tool + r'compiler.exe" -o x -p example.invalid/a',
                     tool + r'xcompile.exe" -o x -p example.invalid/a',
                     tool + r'compile.exe -o x -p example.invalid/a',
                     tool + r'compile.exe"-o x -p example.invalid/a',
                     r'"C:\\go\\compile.exe\" -o x -p example.invalid/a',
                     tool + r'vet.exe" ' + tool + r'compile.exe" -p example.invalid/a',
                     "echo /usr/local/go/pkg/tool/linux_amd64/compile -o x -p example.invalid/a",
                     "/usr/local/go/pkg/tool/linux_amd64/xcompile -o x -p example.invalid/a",
                     "/usr/local/go/pkg/tool/linux_amd64/compile -o x -pack"):
            with self.subTest(line=line):
                self.assertEqual(go_cache.compiled_packages(line), [])

    def test_summary_and_outputs(self):
        calls = []
        with tempfile.TemporaryDirectory() as directory:
            modules = Path(directory) / "mod"
            download = modules / "cache" / "download" / "example.com"
            download.mkdir(parents=True)
            (download / "old.zip").write_bytes(b"x" * 5)

            def run(directory, arguments):
                calls.append((directory, arguments))
                if arguments[0] == "env":
                    return subprocess.CompletedProcess(arguments, 0, stdout=str(modules) + "\n", stderr="")
                if arguments[0] == "list":
                    # Package loading fetches a module version the cache lacked.
                    (download / "new.zip").write_bytes(b"x" * 7)
                    return subprocess.CompletedProcess(arguments, 0, stdout="a\nb\nc\n", stderr="")
                return subprocess.CompletedProcess(arguments, 0, stdout="", stderr=COMPILE_PLAN)
            ticks = iter([10.0, 12.5])
            result = go_cache.probe(["."], run, lambda: next(ticks))
        self.assertEqual(calls, [(".", ["env", "GOMODCACHE"]), (".", ["list", "-deps", "./..."]),
                                 (".", ["build", "-n", "./..."])])
        self.assertEqual(result, {"modules": {".": {"packages": 3,
                                                    "compile": ["example.invalid/bare", "example.invalid/cmd/one",
                                                                "example.invalid/leaf"]}},
                                  "downloaded": 1, "downloaded_bytes": 7, "seconds": 2.5})
        text = go_cache.probe_summary(result, listed=2)
        self.assertIn("| . | 3 | 3 | 0 |", text)
        self.assertIn("The probe took 2.5 s and downloaded 1 module zips", text)
        self.assertIn("`example.invalid/bare`, `example.invalid/cmd/one` and 1 more", text)

    def test_a_failed_probe_warns_and_never_fails_the_job(self):
        with tempfile.TemporaryDirectory() as directory:
            warned = subprocess.run([sys.executable, str(go_cache.ROOT / "tools" / "go_cache.py"), "probe",
                                     str(Path(directory) / "absent")], capture_output=True, text=True, check=True)
        self.assertIn("::warning::Go compile probe failed", warned.stdout)


@unittest.skipUnless(shutil.which("go"), "needs a Go toolchain")
class ProbeBuildTest(unittest.TestCase):
    def test_the_plan_of_this_platform_is_parsed(self):
        # The failure message carries the plan as this platform's go prints it.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "tested"
            root.mkdir()
            (root / "go.mod").write_text("module example.invalid/tested\n\ngo 1.25\n")
            (root / "tested.go").write_text("package tested\n")
            env = {"GOCACHE": str(Path(directory) / "cache"), "GOFLAGS": "", "GOWORK": "off", "GOPROXY": "off"}
            with mock.patch.dict(os.environ, env):
                planned = go_cache.run_go(str(root), ["build", "-n", "./..."])
        text = planned.stderr + planned.stdout
        self.assertEqual(go_cache.compiled_packages(text), ["example.invalid/tested"], text)

    def test_a_source_change_rebuilds_its_package_and_dependents_only(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "tested"
            for name, text in (("go.mod", "module example.invalid/tested\n\ngo 1.25\n"),
                               ("leaf/leaf.go", "package leaf\n\nconst A = 1\n"),
                               ("mid/mid.go", 'package mid\n\nimport "example.invalid/tested/leaf"\n\n'
                                              "const B = leaf.A\n"),
                               ("other/other.go", "package other\n\nconst C = 3\n"),
                               ("cmd/one/main.go", "package main\n\nfunc main() {}\n"),
                               ("cmd/two/main.go", "package main\n\nfunc main() {}\n")):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            env = {"GOCACHE": str(Path(directory) / "cache"), "GOFLAGS": "", "GOWORK": "off", "GOPROXY": "off"}
            with mock.patch.dict(os.environ, env):
                def planned():
                    return go_cache.probe([str(root)])["modules"][str(root)]["compile"]
                cold = planned()
                self.assertTrue({"example.invalid/tested/leaf", "example.invalid/tested/mid",
                                 "example.invalid/tested/other", "example.invalid/tested/cmd/one",
                                 "example.invalid/tested/cmd/two"} <= set(cold), cold)
                self.assertNotIn("main", cold)
                subprocess.run(["go", "build", "./..."], cwd=root, check=True, capture_output=True)
                self.assertEqual(planned(), [])
                # The plan itself wrote nothing: a second plan of the changed
                # tree still names the changed package and its dependent.
                (root / "leaf" / "leaf.go").write_text("package leaf\n\nconst A = 2\n")
                self.assertEqual(planned(), ["example.invalid/tested/leaf", "example.invalid/tested/mid"])
                self.assertEqual(planned(), ["example.invalid/tested/leaf", "example.invalid/tested/mid"])
                subprocess.run(["go", "build", "./..."], cwd=root, check=True, capture_output=True)
                # Of two commands, only the edited one is named.
                (root / "cmd" / "two" / "main.go").write_text("package main\n\nfunc main() { _ = 2 }\n")
                self.assertEqual(planned(), ["example.invalid/tested/cmd/two"])


    def test_downloads_of_package_loading_are_reported(self):
        # An empty module cache and a local file proxy: the probe's package
        # loading fetches the dependency before any build step runs.
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            proxy = base / "proxy" / "example.invalid" / "dep" / "@v"
            proxy.mkdir(parents=True)
            (proxy / "list").write_text("v1.0.0\n")
            (proxy / "v1.0.0.info").write_text('{"Version":"v1.0.0"}')
            (proxy / "v1.0.0.mod").write_text("module example.invalid/dep\n")
            with zipfile.ZipFile(proxy / "v1.0.0.zip", "w") as archive:
                archive.writestr("example.invalid/dep@v1.0.0/go.mod", "module example.invalid/dep\n")
                archive.writestr("example.invalid/dep@v1.0.0/dep.go", "package dep\n\nconst D = 1\n")
            root = base / "tested"
            root.mkdir()
            (root / "go.mod").write_text("module example.invalid/tested\n\ngo 1.25\n\n"
                                         "require example.invalid/dep v1.0.0\n")
            (root / "main.go").write_text('package main\n\nimport "example.invalid/dep"\n\n'
                                          "func main() { _ = dep.D }\n")
            env = {"GOCACHE": str(base / "cache"), "GOMODCACHE": str(base / "mod"), "GOWORK": "off",
                   "GOFLAGS": "-mod=mod", "GOPROXY": (base / "proxy").as_uri(), "GOSUMDB": "off",
                   "GONOSUMDB": "", "GOPRIVATE": ""}
            with mock.patch.dict(os.environ, env):
                first = go_cache.probe([str(root)])
                again = go_cache.probe([str(root)])
                subprocess.run(["go", "clean", "-modcache"], cwd=root, check=True, capture_output=True)
        self.assertEqual(first["downloaded"], 1)
        self.assertGreater(first["downloaded_bytes"], 0)
        self.assertIn("example.invalid/dep", first["modules"][str(root)]["compile"])
        self.assertEqual(again["downloaded"], 0)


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



class TrimTest(unittest.TestCase):
    def test_entries_the_job_neither_used_nor_wrote_are_deleted(self):
        recorded = 1_800_000_000.0
        with tempfile.TemporaryDirectory() as directory:
            build = Path(directory) / "build"
            ages = {"00/stale-a": 2 * 3600, "00/stale-d": 2 * 3600,       # restored, never used
                    "01/hour-a": 3600 - 120, "01/hour-d": 3600 - 120,     # used within Go's hour: not refreshed
                    "02/new-a": -600, "02/new-d": -600,                   # written by the job
                    "fuzz/corpus-a": 9 * 86400, "trim.txt": 9 * 86400, "README": 9 * 86400}
            for name, age in ages.items():
                path = build / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b"x" * 10)
                os.utime(path, (recorded - age, recorded - age))
            # A cached executable is a directory holding one binary.
            executable = build / "03" / "tool-d"
            executable.mkdir(parents=True)
            (executable / "tool").write_bytes(b"x" * 100)
            os.utime(executable, (recorded - 86400, recorded - 86400))
            result = go_cache.trim(build, recorded)
            left = sorted(path.relative_to(build).as_posix() for path in build.rglob("*") if path.is_file())
        self.assertEqual(result, {"kept": 4, "kept_bytes": 40, "referenced": 0, "referenced_bytes": 0,
                                  "deleted": 3, "deleted_bytes": 120})
        self.assertEqual(left, ["01/hour-a", "01/hour-d", "02/new-a", "02/new-d", "README", "fuzz/corpus-a",
                                "trim.txt"])
        summary = go_cache.trim_summary(result)
        self.assertIn("kept 4 entries (0.0 MiB) used or written within the age window", summary)
        self.assertIn("unused entries written by runs up to an hour before this job", summary)
        self.assertIn("deleted 3 entries (0.0 MiB)", summary)
        self.assertEqual(go_cache.trim(Path(directory) / "absent", recorded)["deleted"], 0)

    def test_an_older_output_a_kept_record_names_is_kept(self):
        # Go writes a new action record without touching an output file
        # that already holds the same bytes.
        recorded = 1_800_000_000.0
        shared, unnamed = "ab" + "1" * 62, "cd" + "2" * 62
        with tempfile.TemporaryDirectory() as directory:
            build = Path(directory) / "build"
            files = {"00/new-a": ("v1 %s %s %20d %20d\n" % ("0" * 64, shared, 3, 1), -60),
                     "01/old-a": ("v1 %s %s %20d %20d\n" % ("1" * 64, unnamed, 3, 1), 2 * 3600),
                     "ab/%s-d" % shared: ("abc", 2 * 86400),
                     "cd/%s-d" % unnamed: ("abc", 2 * 86400),
                     "02/garbled-a": ("not an entry", -60)}
            for name, (text, age) in files.items():
                path = build / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
                os.utime(path, (recorded - age, recorded - age))
            result = go_cache.trim(build, recorded)
            left = sorted(path.relative_to(build).as_posix() for path in build.rglob("*") if path.is_file())
        self.assertEqual(left, ["00/new-a", "02/garbled-a", "ab/%s-d" % shared])
        self.assertEqual((result["kept"], result["referenced"], result["deleted"]), (2, 1, 2))
        self.assertIn("kept 1 older outputs (0.0 MiB) that a kept action record names",
                      go_cache.trim_summary(result))

    def test_record_then_trim_and_a_failed_trim_warns(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            modules, build = root / "mod", root / "build"
            (build / "00").mkdir(parents=True)
            old = build / "00" / "aa-d"
            old.write_bytes(b"x")
            os.utime(old, (time.time() - 3 * 3600, time.time() - 3 * 3600))
            env = dict(os.environ, GO_CACHE_PATHS="%s\n%s\n" % (modules, build),
                       GITHUB_STEP_SUMMARY=str(root / "summary"))
            script = [sys.executable, str(go_cache.ROOT / "tools" / "go_cache.py")]
            subprocess.run(script + ["census", "record", str(root / "state.json")], env=env, check=True,
                           capture_output=True)
            self.assertIsInstance(json.loads((root / "state.json").read_text())["recorded"], float)
            (build / "00" / "bb-a").write_bytes(b"x")
            subprocess.run(script + ["trim", str(root / "state.json")], env=env, check=True, capture_output=True)
            self.assertEqual(sorted(path.name for path in (build / "00").iterdir()), ["bb-a"])
            self.assertIn("### Go build cache trim", (root / "summary").read_text(encoding="utf-8"))
            # A state without a start time (or none at all) leaves the cache whole and never fails the job.
            (root / "old.json").write_text(json.dumps({"modules": {}, "build": {}}))
            for state in ("old.json", "absent.json"):
                warned = subprocess.run(script + ["trim", str(root / state)], env=env, capture_output=True,
                                        text=True, check=True)
                self.assertIn("::warning::Go build cache trim failed", warned.stdout)
            self.assertEqual(sorted(path.name for path in (build / "00").iterdir()), ["bb-a"])


class TrimBuildTest(unittest.TestCase):
    def test_a_trimmed_cache_still_supplies_the_next_build(self):
        # A restored archive holds outputs of an older revision: here the
        # package `gone`, which the tested revision no longer has. After the
        # job's build, trim deletes those outputs and keeps every entry the
        # build used, so the same tree plans no compiler run from the trimmed
        # cache, and a package built only before the trim is compiled again.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "tested"
            for name, text in (("go.mod", "module example.invalid/tested\n\ngo 1.25\n"),
                               ("leaf/leaf.go", "package leaf\n\nconst A = 1\n"),
                               ("mid/mid.go", 'package mid\n\nimport "example.invalid/tested/leaf"\n\n'
                                              "const B = leaf.A\n"),
                               ("gone/gone.go", "package gone\n\nconst C = 3\n"),
                               ("cmd/one/main.go", "package main\n\nfunc main() {}\n")):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            cache = Path(directory) / "cache"
            env = {"GOCACHE": str(cache), "GOFLAGS": "", "GOWORK": "off", "GOPROXY": "off"}
            with mock.patch.dict(os.environ, env):
                def planned():
                    return go_cache.probe([str(root)])["modules"][str(root)]["compile"]
                subprocess.run(["go", "build", "./..."], cwd=root, check=True, capture_output=True)
                # The archive's times: two days old, as a restore keeps them.
                aged = time.time() - 2 * 86400
                for path in cache.rglob("*"):
                    os.utime(path, (aged, aged))
                recorded = time.time()
                gone = root / "gone" / "gone.go"
                text = gone.read_text()
                gone.unlink()
                gone.parent.rmdir()
                subprocess.run(["go", "build", "./..."], cwd=root, check=True, capture_output=True)
                result = go_cache.trim(cache, recorded)
                self.assertGreater(result["deleted"], 0, result)
                self.assertGreater(result["kept"], 0, result)
                self.assertEqual(planned(), [])
                gone.parent.mkdir()
                gone.write_text(text)
                self.assertEqual(planned(), ["example.invalid/tested/gone"])


    def test_a_new_record_for_already_cached_output_keeps_that_output(self):
        # Vet a package, age the cache as a restore of an older entry would
        # keep it, then vet a differently named package with the same
        # content: Go writes a new action record naming the existing output
        # without refreshing it. The trimmed cache must still supply the
        # next identical vet, as the untrimmed one does.
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "tested"
            (root / "p").mkdir(parents=True)
            (root / "go.mod").write_text("module example.invalid/tested\n\ngo 1.25\n")
            (root / "p" / "p.go").write_text("package p\n\nconst A = 1\n")
            cache = Path(directory) / "cache"
            env = {"GOCACHE": str(cache), "GOFLAGS": "", "GOWORK": "off", "GOPROXY": "off"}
            with mock.patch.dict(os.environ, env):
                def vet_runs():
                    run = subprocess.run(["go", "vet", "-x", "./..."], cwd=root, check=True, capture_output=True,
                                         text=True)
                    return run.stderr.count("vet.cfg")
                vet_runs()
                aged = time.time() - 2 * 86400
                for path in cache.rglob("*"):
                    os.utime(path, (aged, aged))
                recorded = time.time()
                shutil.rmtree(root / "p")
                (root / "q").mkdir()
                (root / "q" / "q.go").write_text("package q\n\nconst A = 1\n")
                vet_runs()
                result = go_cache.trim(cache, recorded)
                self.assertGreater(result["referenced"], 0, result)
                self.assertEqual(vet_runs(), 0)


if __name__ == "__main__":
    unittest.main()
