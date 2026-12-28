"""Check the report rules on fixed samples and one real pair of revisions."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

import benchmark_comparison as comparison
from publish_pr_report import BENCHMARK

ROOT = Path(__file__).resolve().parents[2]


class RuleTests(unittest.TestCase):
    def test_only_separate_ranges_beyond_the_threshold_are_a_difference(self):
        for unit, base, head, want in (
                ("ns/op", [100, 104], [120, 130], True), ("ns/op", [120, 130], [100, 104], True),
                ("ns/op", [100, 125], [120, 130], False), ("ns/op", [100, 101], [102, 103], False),
                ("cpu-ns/op", [100, 101], [102, 103], False), ("B/op", [100, 101], [102, 103], True),
                ("B/op", [4194592, 4194595], [4194600, 4194603], False), ("allocs/op", [2, 2], [3, 3], True),
                ("allocs/op", [2, 2], [2, 2], False), ("allocs/op", [0, 0], [1, 1], True),
                ("allocs/op", [1, 1], [0, 0], True), ("allocs/op", [0, 0], [0, 0], False),
                # Live heap deltas are signed.
                ("released-B", [-10000, -10000], [-9999, -9999], False), ("released-B", [-10000, -10000], [-9000, -9000], True),
                ("released-B", [-9000, -9000], [-10000, -10000], True), ("released-B", [-10, -10], [10, 10], True)):
            with self.subTest(unit=unit, base=base, head=head):
                self.assertEqual(comparison.separated(unit, base, head), want)

    def test_a_change_from_a_negative_value_keeps_its_direction(self):
        self.assertEqual(comparison.shown({"base": -10000, "head": -9000}), "-10,000 → -9,000 (+10.0%)")
        self.assertEqual(comparison.shown({"base": -9000, "head": -10000}), "-9,000 → -10,000 (-11.1%)")

    def test_a_metric_needs_a_sample_from_every_run_of_both_sides(self):
        full, short = [1] * comparison.ROUNDS, [1] * (comparison.ROUNDS - 1)
        rows, paired, unpaired, incomplete = comparison.compare({"wire": {
            "base": {"BenchmarkOnce": {"ns/op": [100]}, "BenchmarkPart": {"B/op": full, "peak-B": full}},
            "head": {"BenchmarkOnce": {"ns/op": [130]}, "BenchmarkPart": {"B/op": full, "peak-B": [9 * n for n in short], "new-B": full}}}})
        self.assertEqual((rows, paired, unpaired), ([], 1, {"base": [], "head": []}))
        self.assertEqual(incomplete, ["wire BenchmarkOnce ns/op", "wire BenchmarkPart new-B", "wire BenchmarkPart peak-B"])
        text, _ = comparison.render(rows, paired, unpaired, incomplete, [], [], ["wire"])
        self.assertIn("Compared 1 benchmarks", text)
        self.assertIn("Not compared because some runs gave no sample: wire BenchmarkOnce ns/op, wire", text)

    def test_unpaired_benchmarks_are_named_and_never_compared(self):
        same, more = {"allocs/op": [1] * comparison.ROUNDS}, {"allocs/op": [3] * comparison.ROUNDS}
        rows, paired, unpaired, incomplete = comparison.compare({
            "client/osd": {"base": {"BenchmarkOld": same, "BenchmarkBoth": same},
                           "head": {"BenchmarkNew": same, "BenchmarkBoth": more}},
            "client/new": {"head": {"BenchmarkFirst": same}}})
        self.assertEqual(rows, [{"package": "client/osd", "benchmark": "BenchmarkBoth", "metric": "allocs/op", "base": 1, "head": 3}])
        self.assertEqual((paired, unpaired, incomplete), (1, {
            "base": ["client/osd BenchmarkOld"], "head": ["client/new BenchmarkFirst", "client/osd BenchmarkNew"]}, []))

    def test_sides_alternate_and_a_failed_package_is_not_compared(self):
        calls = []

        def measure(_, source, package, binary):
            calls.append((package, source))
            return None if (package, source) == ("b", "H") else [
                {"name": "BenchmarkX-2", "iterations": 64, "ns/op": 5.0, "MB/s": 9.0}]

        with mock.patch.object(comparison, "measure", side_effect=measure), mock.patch("builtins.print"):
            samples, failed = comparison.collect_samples(None, {"base": "B", "head": "H"},
                                                         {"a": {"base": 1, "head": 2}, "b": {"base": 1, "head": 2}})
        self.assertEqual([side for package, side in calls if package == "a"], ["B", "H", "H", "B"] * (comparison.ROUNDS // 2))
        self.assertEqual([side for package, side in calls if package == "b"], ["B", "H"])
        self.assertEqual(samples, {"a": {side: {"BenchmarkX": {"ns/op": [5.0] * comparison.ROUNDS}} for side in ("base", "head")}})
        self.assertEqual(failed, [("b", "head")])

    def test_measurement_contracts_of_the_benchmarks_are_kept(self):
        lines = {"BenchmarkIdleSessionMemory": "BenchmarkIdleSessionMemory-2 1 9 ns/op 5 idle-B/session 8 B/op 1 allocs/op\n"}

        def run(_, binary, *args, **options):
            flags = dict(arg.split("=", 1) for arg in args if "=" in arg)
            calls.append((flags["-test.bench"], flags["-test.benchtime"], flags["-test.skip"].split("|")[1:]))
            return lines.get(flags["-test.bench"].strip("^$"), "PASS\n")

        common = "%dx" % comparison.ITERATIONS
        for package, want in (
                ("wire", [(".", common, [])]), ("client/osd", [(".", common, ["^BenchmarkObjectReplyLive$"])]),
                ("messenger", [(".", common, ["^BenchmarkIdleSessionMemory$", "^BenchmarkLinkRetention$"]),
                               ("^BenchmarkIdleSessionMemory$", "1x", []), ("^BenchmarkLinkRetention$", "1x", [])])):
            calls = []
            with self.subTest(package=package), mock.patch.object(comparison, "run", side_effect=run):
                rows = comparison.measure(None, Path("source"), package, Path("binary"))
                self.assertEqual(calls, want)
        self.assertEqual(rows, [{"name": "BenchmarkIdleSessionMemory-2", "iterations": 1, "idle-B/session": 5, "B/op": 8, "allocs/op": 1}])

    def test_every_benchmark_that_asks_for_one_iteration_leaves_the_common_run(self):
        apart = {(package, name) for package, names in comparison.SINGLE.items() for name in names} | set(comparison.UNSUITABLE.items())
        declared, asking = set(), set()
        for name in subprocess.check_output(["git", "ls-files", "*_test.go"], cwd=ROOT, text=True).split():
            for comment, benchmark in re.findall(r"(?m)((?:^//.*\n)*)^func (Benchmark\w*)\(", (ROOT / name).read_text(encoding="utf-8")):
                declared.add((Path(name).parent.as_posix(), benchmark))
                if "-benchtime=1x" in comment:
                    asking.add((Path(name).parent.as_posix(), benchmark))
        self.assertLessEqual(asking, apart)
        self.assertLessEqual(apart, declared)

    def test_report_ranks_increases_and_exact_metrics_first(self):
        def row(name, metric, base, head, package="client/osd"):
            return {"package": package, "benchmark": "Benchmark" + name, "metric": metric, "base": base, "head": head}

        rows = [row("Slow", "ns/op", 100, 900), row("Small|x", "allocs/op", 0, 2), row("Big", "B/op", 2000000, 3000000),
                row("Big", "allocs/op", 4, 3), row("Big", "cpu-ns/op", 10, 20), row("Fast", "ns/op", 200, 100, "message")]
        text, details = comparison.render(rows, 7, {"base": [], "head": ["client/osd BenchmarkNew"]}, [], [("wire", "head")],
                                          ["client/osd", "client/mds"], ["client/osd", "message", "wire"])
        self.assertIn("Compared 7 benchmarks in 3 affected packages", text)
        self.assertIn("4 metrics are higher in head and 2 lower", text)
        self.assertIn("Not compared because the benchmarks failed: wire (head).", text)
        self.assertIn("Test files changed too in client/osd.", text)
        self.assertNotIn("client/mds", text)
        self.assertEqual([line for line in text.splitlines() if line.startswith("| ")][2:], [
            "| client/osd | Small&#124;x | 0 → 2 |  |  |  |",
            "| client/osd | Big | 4 → 3 (-25.0%) | 2,000,000 → 3,000,000 (+50.0%) |  | cpu-ns/op 10 → 20 (+100.0%) |",
            "| client/osd | Slow |  |  | 100 → 900 (+800.0%) |  |",
            "| message | Fast |  |  | 200 → 100 (-50.0%) |  |"])
        self.assertIn("Benchmarks only in head: client/osd BenchmarkNew.", details)
        self.assertNotIn("|", comparison.render([], 7, {"base": [], "head": []}, [], [], [], ["wire"])[0])

    def test_one_package_cannot_crowd_out_another(self):
        rows = [{"package": "internal/transport", "benchmark": "Benchmark%d" % n, "metric": "B/op", "base": 1, "head": 9}
                for n in range(comparison.PACKAGE_ROWS + 3)]
        rows.append({"package": "wire", "benchmark": "BenchmarkLast", "metric": "ns/op", "base": 9, "head": 1})
        lines = comparison.table(rows)
        self.assertEqual(sum(line.startswith("| internal/transport") for line in lines), comparison.PACKAGE_ROWS)
        self.assertIn("| wire | Last |  |  | 9 → 1 (-88.9%) |  |", lines)
        self.assertIn("Changed benchmarks not shown: 3 of internal/transport. See comparison.json.", lines)


@unittest.skipUnless(shutil.which("go") and shutil.which("git"), "requires Go and Git")
class RevisionTests(unittest.TestCase):
    def test_measures_only_packages_whose_benchmark_binary_changed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "repository"
            env = dict(os.environ, GITHUB_BASE_REF="develop", CGO_ENABLED="1", GITHUB_OUTPUT=str(Path(directory) / "outputs"), GITHUB_STEP_SUMMARY="",
                       GIT_AUTHOR_NAME="Quality test", GIT_AUTHOR_EMAIL="quality@example.invalid",
                       GIT_COMMITTER_NAME="Quality test", GIT_COMMITTER_EMAIL="quality@example.invalid")
            Path(env["GITHUB_OUTPUT"]).touch()

            def run(*args):
                result = subprocess.run(args, cwd=root, env=env, text=True, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, timeout=180)
                self.assertEqual(result.returncode, 0, result.stdout)
                return result.stdout.strip()

            def commit():
                run("git", "add", ".")
                run("git", "-c", "commit.gpgsign=false", "commit", "-qm", "Revision")
                return run("git", "rev-parse", "HEAD")

            def compare(base, head, name):
                output = Path(directory) / name
                run("python3", str(ROOT / ".github/scripts/benchmark_comparison.py"), "--base", base, "--head", head, "--output", str(output))
                return output

            for package in ("changed", "steady"):
                (root / "client" / package).mkdir(parents=True)
                (root / "client" / package / "p.go").write_text(
                    "package %s\n\nvar Sink []byte\n\nfunc Work() { Sink = make([]byte, 64) }\n" % package)
                (root / "client" / package / "p_test.go").write_text(
                    "package %s\n\nimport \"testing\"\n\nfunc BenchmarkWork(b *testing.B) {\n\tfor b.Loop() {\n\t\tWork()\n\t}\n}\n" % package)
            (root / "go.mod").write_text("module example.invalid/library\n\ngo 1.25.0\n")
            run("git", "init", "-q")
            base = commit()
            source = root / "client/changed/p.go"
            source.write_text(source.read_text() + "// A trailing comment builds the same binary.\n")
            comment = commit()
            self.assertFalse(compare(base, comment, "comment").exists())
            self.assertEqual(Path(env["GITHUB_OUTPUT"]).read_text(), "")
            source.write_text(source.read_text().replace("Sink = make([]byte, 64)", "Sink = append(make([]byte, 64), make([]byte, 512)...)"))
            head = commit()
            output = compare(comment, head, "report")
            self.assertEqual(Path(env["GITHUB_OUTPUT"]).read_text(), "report=true\n")
            self.assertEqual({path.name for path in output.iterdir()}, BENCHMARK.files)
            receipt = json.loads((output / "receipt.json").read_text())
            self.assertEqual((receipt["schema"], receipt["status"], receipt["target_ref"]), (BENCHMARK.schema, "complete", "develop"))
            self.assertEqual((receipt["base"], receipt["head"]), (comment, head))
            # The receipt describes the measured build, not the calling shell.
            self.assertEqual(receipt["go_environment"]["CGO_ENABLED"], comparison.ENVIRONMENT["CGO_ENABLED"])
            result = json.loads((output / "comparison.json").read_text())
            self.assertEqual(list(result["samples"]), ["client/changed"])
            self.assertIn("B/op", [row["metric"] for row in result["changed"] if row["head"] > row["base"]])
            self.assertRegex((output / "summary.md").read_text(encoding="utf-8"), r"\| client/changed \| Work \| .* \| 64 → ")


if __name__ == "__main__":
    unittest.main()
