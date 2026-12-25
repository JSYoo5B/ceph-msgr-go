"""A tested revision and its controller agree on the daemon of every job."""
import copy
import json
from pathlib import Path
import shutil
import tempfile
import textwrap
import unittest

import native_env
import release_pins
from test_native_env import WORKFLOW, run_preserve_tools

TOOLS = Path(native_env.__file__).resolve().parent
DOCUMENT = json.loads((TOOLS / native_env.RELEASES_FILE).read_text(encoding="utf-8"))
JOB = {"key": "aes", "service": "aes", "family": "4", "test_run": "^TestCephIntegration$"}


def changed(family, **fields):
    document = copy.deepcopy(DOCUMENT)
    document["releases"][family].update(fields)
    return json.dumps(document)


SAME = json.dumps(DOCUMENT, indent=4)
PATCH = changed("tentacle", version="20.2.99", commit="b" * 40, image="quay.io/ceph/ceph:v20.2.99@sha256:" + "0" * 64)


class ReleasePinTests(unittest.TestCase):
    def test_a_job_needs_its_own_family_pinned_alike_in_both_copies(self):
        digest = changed("tentacle", image=native_env.IMAGE[:-64] + "0" * 64)
        family = changed("umbrella", commit="b" * 40)
        absent = copy.deepcopy(DOCUMENT)
        del absent["releases"]["umbrella"]
        absent = json.dumps(absent)
        other = dict(JOB, ceph="umbrella")
        historical = dict(JOB, image="quay.io/ceph/ceph:v20.2.4@sha256:" + "1" * 64)
        tools, fixture = release_pins.TESTED_DEFINITIONS
        cases = (
            (JOB, SAME, SAME, None), (historical, SAME, SAME, None), (other, SAME, SAME, None),
            (JOB, PATCH, PATCH, "pins quay.io/ceph/ceph:v20.2.99"), (historical, PATCH, PATCH, "v20.2.99"),
            (JOB, digest, digest, "0" * 64), (other, PATCH, PATCH, None),
            # The native clients read one copy, the fixture the other.
            (JOB, PATCH, SAME, tools), (JOB, SAME, PATCH, fixture),
            (JOB, family, family, None), (other, family, family, "at " + "b" * 40),
            (other, absent, absent, "pins no umbrella"),
            (JOB, json.dumps(dict(DOCUMENT, reference="squid")), SAME, "reference squid"),
            (JOB, "{", SAME, "unusable"), (JOB, "[]", SAME, "unusable"), (JOB, SAME, None, "has no " + fixture),
        )
        for number, (params, first, second, message) in enumerate(cases):
            def read(path):
                text = {tools: first, fixture: second}[path]
                if text is None:
                    raise FileNotFoundError(path)
                return text
            with self.subTest(case=number):
                problem = release_pins.problem(params, read)
                if message is None:
                    self.assertIsNone(problem)
                else:
                    self.assertIn(message, problem)

    def test_every_native_job_checks_the_pins_before_it_pulls(self):
        """Run the staging and the check of the workflow on small trees."""
        workflow = WORKFLOW.read_text(encoding="utf-8")

        def block(step):
            text = workflow.split("        id: %s\n" % step, 1)[1].split("run: |\n", 1)[1]
            return textwrap.dedent(text.split("\n      - ", 1)[0])

        self.assertLess(workflow.index("id: bind_commit\n"), workflow.index("id: release_pins\n"))
        self.assertLess(workflow.index("id: release_pins\n"), workflow.index("id: image_restore\n"))
        for case, tested, approved, base_has_check, passes in (
                ("identical", SAME, "", True, True), ("differing", PATCH, "", True, False),
                ("reviewed change", PATCH, PATCH, True, True), ("stale approval", SAME, PATCH, True, False),
                ("earlier base", PATCH, "", False, True)):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                trusted, runner = root / ".trusted-native" / "tools", root / "runner"
                trusted.mkdir(parents=True)
                runner.mkdir()
                for path in TOOLS.glob("*.py"):
                    if base_has_check or path.name != "release_pins.py":
                        shutil.copyfile(path, trusted / path.name)
                shutil.copyfile(TOOLS / native_env.RELEASES_FILE, trusted / native_env.RELEASES_FILE)
                for path in release_pins.TESTED_DEFINITIONS:
                    (root / path).parent.mkdir(parents=True)
                    (root / path).write_text(tested, encoding="utf-8")
                staged = run_preserve_tools(block("preserve_tools"), root, RUNNER_TEMP=str(runner),
                                            GITHUB_OUTPUT=str(root / "output"), PR_RELEASES=approved)
                self.assertEqual(staged.returncode, 0, staged.stderr)
                result = run_preserve_tools(block("release_pins"), root, RUNNER_TEMP=str(runner),
                                            MATRIX_JSON=json.dumps(JOB))
                self.assertEqual(result.returncode == 0, passes, result.stdout + result.stderr)
                self.assertEqual("of the tested revision pins" in result.stdout, not passes)


if __name__ == "__main__":
    unittest.main()
