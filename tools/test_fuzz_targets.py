import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import fuzz_targets as fuzz


def events(*values):
    return "\n".join(json.dumps(v) for v in values) + "\n"


class FuzzTargetsTests(unittest.TestCase):
    def test_compiled_inventory_detects_added_removed_and_ambiguous_targets(self):
        output = events({"Action": "output", "Package": "example.test/m/internal/a", "Output": "FuzzA\n"},
                        {"Action": "output", "Package": "example.test/m/internal/a", "Output": "ok pkg 0.1s\n"})
        self.assertEqual(fuzz.compiled_events(output, "example.test/m"), [("internal/a", "FuzzA")])
        for bad in ("", output + output, output.replace("example.test/m", "elsewhere/m"), "not json"):
            with self.assertRaises(ValueError):
                fuzz.compiled_events(bad, "example.test/m")
        for expected, actual in (([], [("a", "FuzzA")]), ([("a", "FuzzA")], [])):
            with self.assertRaises(ValueError):
                fuzz.compare(expected, actual)

    def test_manifest_rejects_duplicates_paths_and_empty_selection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / fuzz.INVENTORY
            path.parent.mkdir(parents=True)
            for targets in ([], [{"package":"../escape", "test":"FuzzA"}],
                            [{"package":"a", "test":"FuzzA"}]*2,
                            [{"package":"a", "test":"FuzzA/sub"}]):
                path.write_text(json.dumps({"version":1, "targets":targets}))
                with self.assertRaises(ValueError):
                    fuzz.inventory(root)

    def test_completion_requires_target_run_pass_and_package_pass(self):
        valid = [{"Action":"run", "Test":"FuzzA"}, {"Action":"pass", "Test":"FuzzA"}, {"Action":"pass"}]
        self.assertTrue(fuzz.completed(events(*valid), "FuzzA"))
        for bad in (valid[1:], valid[:-1], valid + [valid[0]],
                    [{"Action":"skip", "Test":"FuzzA"}, {"Action":"pass"}],
                    valid + [{"Action":"fail"}]):
            self.assertFalse(fuzz.completed(events(*bad), "FuzzA"))
        self.assertFalse(fuzz.completed(events(*valid), "FuzzOther"))

    def test_zero_exit_with_no_matching_test_is_a_failure_with_retained_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "results"
            def run(*args, **kwargs):
                kwargs["stdout"].write(events({"Action":"pass"}))
                return mock.Mock(returncode=0)
            with mock.patch.object(fuzz.subprocess, "run", side_effect=run):
                code = fuzz.run_targets(Path(directory), [("internal/a", "FuzzA")], output, "1s")
            self.assertEqual(code, 1)
            report = json.loads((output / "results.json").read_text())
            self.assertEqual(report["results"][0]["outcome"], "failed")
            self.assertTrue(report["complete"])
            self.assertTrue((output / report["results"][0]["log"]).exists())

    def test_only_new_inputs_from_unsuccessful_targets_are_saved(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "results"
            corpus = root / "internal/a/testdata/fuzz"
            seed = corpus / "FuzzA/seed"
            seed.parent.mkdir(parents=True)
            seed.write_bytes(b"existing")

            def run(args, **kwargs):
                name = args[args.index("-fuzz") + 1].strip("^$")
                folder = corpus / name
                folder.mkdir(exist_ok=True)
                (folder / "new").write_bytes(name.encode())
                if name == "FuzzA":
                    (folder / "link").symlink_to(seed)
                    (folder / "other").write_bytes(b"second")
                    return mock.Mock(returncode=1)
                if name == "FuzzB":
                    raise fuzz.subprocess.TimeoutExpired(args, 120)
                kwargs["stdout"].write(events({"Action": "run", "Test": name},
                                              {"Action": "pass", "Test": name}, {"Action": "pass"}))
                return mock.Mock(returncode=0)

            targets = [("internal/a", name) for name in ("FuzzA", "FuzzB", "FuzzC")]
            with mock.patch.object(fuzz.subprocess, "run", side_effect=run):
                self.assertEqual(fuzz.run_targets(root, targets, output, "1s"), 1)
            rows = json.loads((output / "results.json").read_text())["results"]
            self.assertEqual([row["outcome"] for row in rows], ["failed", "timeout", "passed"])
            prefix = "internal/a/testdata/fuzz/"
            self.assertEqual([row["inputs"] for row in rows],
                             [[prefix + "FuzzA/new", prefix + "FuzzA/other"], [prefix + "FuzzB/new"], []])
            saved = {p.relative_to(output / prefix).as_posix(): p.read_bytes()
                     for p in (output / prefix).rglob("*") if p.is_file()}
            self.assertEqual(saved, {"FuzzA/new": b"FuzzA", "FuzzA/other": b"second", "FuzzB/new": b"FuzzB"})

    def test_each_target_runs_at_the_ci_fuzztime_within_its_two_bounds(self):
        with tempfile.TemporaryDirectory() as directory:
            calls = []
            def run(args, **kwargs):
                calls.append((args, kwargs["timeout"]))
                kwargs["stdout"].write(events({"Action": "run", "Test": "FuzzA"}, {"Action": "pass", "Test": "FuzzA"},
                                              {"Action": "pass"}))
                return mock.Mock(returncode=0)
            with mock.patch.object(fuzz, "verify", return_value=[("internal/a", "FuzzA")]), \
                    mock.patch.object(fuzz.subprocess, "run", side_effect=run):
                self.assertEqual(fuzz.main(["run", "--output", str(Path(directory) / "results")]), 0)
            args, timeout = calls[0]
            self.assertIn("-fuzztime=20s", args)
            self.assertIn("-timeout=90s", args)
            self.assertEqual(timeout, 120)

    def test_a_run_stopped_from_outside_leaves_its_finished_targets_as_incomplete(self):
        # A step or job limit stops the runner between or inside targets; the
        # evidence it leaves must not read as a complete run.
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "results"
            seen = []
            def run(args, **kwargs):
                seen.append(json.loads((output / "results.json").read_text()))
                if len(seen) == 2:
                    raise KeyboardInterrupt
                kwargs["stdout"].write(events({"Action": "run", "Test": "FuzzA"}, {"Action": "pass", "Test": "FuzzA"},
                                              {"Action": "pass"}))
                return mock.Mock(returncode=0)
            with mock.patch.object(fuzz.subprocess, "run", side_effect=run), self.assertRaises(KeyboardInterrupt):
                fuzz.run_targets(Path(directory), [("internal/a", "FuzzA"), ("internal/b", "FuzzB")], output, "1s")
            self.assertEqual((seen[0]["complete"], seen[0]["results"]), (False, []))
            self.assertEqual((seen[1]["complete"], [r["outcome"] for r in seen[1]["results"]]), (False, ["passed"]))
            final = json.loads((output / "results.json").read_text())
            self.assertEqual((final["complete"], final["expected"], len(final["results"])), (False, 2, 1))

    def test_repository_workflow_uses_inventory_and_bounded_runner(self):
        targets = fuzz.inventory(fuzz.ROOT)
        self.assertIn(("internal/proto/mds", "FuzzDecodeCaps"), targets)
        self.assertIn(("wire", "FuzzDecoder"), targets)
        workflow = (fuzz.ROOT / ".github/workflows/platform-checks.yml").read_text()
        section = workflow.split("  fuzz:\n", 1)[1].split("  windows-ceph:\n", 1)[0]
        self.assertIn("tools/fuzz_targets.py run", section)
        self.assertNotIn("-fuzz '^Fuzz", section)
        # tools/test_platform_fuzz_budget.py checks the job's phases and budget.
        basic = (fuzz.ROOT / ".github/workflows/ci.yml").read_text()
        self.assertIn("bash tools/check.sh fuzz", basic)
        checks = (fuzz.ROOT / "tools/check.sh").read_text().split("    fuzz)")[1].split(";;")[0]
        self.assertIn("tools/fuzz_targets.py verify", checks)
        self.assertNotIn("tools/fuzz_targets.py run", checks)
        self.assertNotIn("tools/fuzz_targets.py run", basic)


if __name__ == "__main__":
    unittest.main()
